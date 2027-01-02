//                           _       _
// __      _____  __ ___   ___  __ _| |_ ___
// \ \ /\ / / _ \/ _` \ \ / / |/ _` | __/ _ \
//  \ V  V /  __/ (_| |\ V /| | (_| | ||  __/
//   \_/\_/ \___|\__,_| \_/ |_|\__,_|\__\___|
//
//  Copyright © 2016 - 2026 Weaviate B.V. All rights reserved.
//
//  CONTACT: hello@weaviate.io
//

package rest

import (
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"math/big"
	"net"
	"reflect"
	"testing"
	"time"

	"github.com/sirupsen/logrus"

	enterrors "github.com/weaviate/weaviate/entities/errors"
)

func TestCreateErrorResponseObject(t *testing.T) {
	testResults := createErrorResponseObject("error message 1", "error message 2")

	// check which type is used
	if typeName := reflect.TypeOf(testResults); typeName.Kind() == reflect.Pointer {
		if typeName.Elem().Name() != "ErrorResponse" {
			t.Error("Wrong struct used, should be ErrorResponse but is: ", typeName.Elem().Name())
		}
	} else {
		t.Error("Wrong struct used, should be ErrorResponse but is: ", typeName.Name())
	}
}

// TestConfigureTLSEnablesX25519 checks that the HTTPS listener keeps Go's
// default key exchanges. server.go, which is generated, pins the key exchange
// to P-256 before configureTLS runs; that leaves clients that offer X25519
// only without a usable handshake.
func TestConfigureTLSEnablesX25519(t *testing.T) {
	certificate, roots := newTestCertificate(t)

	// The same fields server.go sets before it calls configureTLS.
	serverConfig := &tls.Config{
		PreferServerCipherSuites: true,
		CurvePreferences:         []tls.CurveID{tls.CurveP256},
		NextProtos:               []string{"h2", "http/1.1"},
		MinVersion:               tls.VersionTLS12,
		Certificates:             []tls.Certificate{certificate},
	}
	configureTLS(serverConfig)

	if serverConfig.CurvePreferences != nil {
		t.Errorf("configureTLS left CurvePreferences at %v, want Go's defaults",
			serverConfig.CurvePreferences)
	}

	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	defer listener.Close()

	serverErr := make(chan error, 1)
	serverDone := enterrors.GoWrapperWithErrorCh(func() {
		conn, err := listener.Accept()
		if err != nil {
			serverErr <- err
			return
		}
		tlsConn := tls.Server(conn, serverConfig)
		err = tlsConn.Handshake()
		_ = tlsConn.Close()
		serverErr <- err
	}, logrus.New())

	client, err := tls.Dial("tcp", listener.Addr().String(), &tls.Config{
		RootCAs:          roots,
		ServerName:       "localhost",
		CurvePreferences: []tls.CurveID{tls.X25519},
		MinVersion:       tls.VersionTLS12,
	})
	if err != nil {
		t.Fatalf("handshake from an X25519-only client: %v", err)
	}
	defer client.Close()

	if got := client.ConnectionState().CurveID; got != tls.X25519 {
		t.Fatalf("negotiated key exchange %v, want %v", got, tls.X25519)
	}
	var handshakeErr error
	select {
	case handshakeErr = <-serverErr:
	case err := <-serverDone:
		if err != nil {
			t.Fatalf("server goroutine: %v", err)
		}
		handshakeErr = <-serverErr
	case <-time.After(10 * time.Second):
		t.Fatal("timed out waiting for the server handshake")
	}
	if handshakeErr != nil {
		t.Fatalf("server handshake: %v", handshakeErr)
	}
}

// newTestCertificate returns a self-signed certificate for localhost and a
// pool that trusts it.
func newTestCertificate(t *testing.T) (tls.Certificate, *x509.CertPool) {
	t.Helper()

	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatalf("generate key: %v", err)
	}

	template := &x509.Certificate{
		SerialNumber:          big.NewInt(1),
		Subject:               pkix.Name{CommonName: "localhost"},
		DNSNames:              []string{"localhost"},
		NotBefore:             time.Now().Add(-time.Hour),
		NotAfter:              time.Now().Add(time.Hour),
		KeyUsage:              x509.KeyUsageDigitalSignature | x509.KeyUsageCertSign,
		ExtKeyUsage:           []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
		BasicConstraintsValid: true,
		IsCA:                  true,
	}

	der, err := x509.CreateCertificate(rand.Reader, template, template, &key.PublicKey, key)
	if err != nil {
		t.Fatalf("create certificate: %v", err)
	}

	leaf, err := x509.ParseCertificate(der)
	if err != nil {
		t.Fatalf("parse certificate: %v", err)
	}

	roots := x509.NewCertPool()
	roots.AddCert(leaf)

	return tls.Certificate{
		Certificate: [][]byte{der},
		PrivateKey:  key,
		Leaf:        leaf,
	}, roots
}
