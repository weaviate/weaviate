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

package grpcweb

import (
	"bytes"
	"cmp"
	"context"
	"encoding/json"
	"io"
	"math"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/sirupsen/logrus/hooks/test"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"

	"github.com/weaviate/weaviate/adapters/handlers/grpc/v1/auth"
	"github.com/weaviate/weaviate/adapters/handlers/rest/state"
	"github.com/weaviate/weaviate/entities/models"
	pb "github.com/weaviate/weaviate/grpc/generated/protocol/v1"
	"github.com/weaviate/weaviate/usecases/config"
)

// deadlineRecorder records the deadline of the last call it served.
type deadlineRecorder struct {
	pb.UnimplementedWeaviateServer
	deadline    time.Time
	hasDeadline bool
}

func (d *deadlineRecorder) record(ctx context.Context) {
	d.deadline, d.hasDeadline = ctx.Deadline()
}

func (d *deadlineRecorder) Search(ctx context.Context, _ *pb.SearchRequest) (*pb.SearchReply, error) {
	d.record(ctx)
	return &pb.SearchReply{}, nil
}

func (d *deadlineRecorder) Aggregate(ctx context.Context, _ *pb.AggregateRequest) (*pb.AggregateReply, error) {
	d.record(ctx)
	return &pb.AggregateReply{}, nil
}

func (d *deadlineRecorder) TenantsGet(ctx context.Context, _ *pb.TenantsGetRequest) (*pb.TenantsGetReply, error) {
	d.record(ctx)
	return &pb.TenantsGetReply{}, nil
}

// TestGrpcWebQueryDeadline pins that a grpc-web Search or Aggregate call
// reaches the gRPC service with the write timeout of the server that accepted
// it as its deadline, unless the client asks for a shorter one, and that other
// calls, and calls to a server without a write timeout, keep the client's.
// The client's timeout starts when the request arrives, so a slow credential
// check does not extend it. A timeout that ends during authentication fails
// the call with deadline_exceeded before it reaches the service.
func TestGrpcWebQueryDeadline(t *testing.T) {
	const writeTimeout = time.Hour

	tests := []struct {
		name          string
		method        string
		grpcWeb       bool // grpc-web protocol with a Grpc-Timeout header, otherwise Connect with Connect-Timeout-Ms
		writeTimeout  time.Duration
		clientTimeout time.Duration
		wantTimeout   time.Duration // 0 for no deadline
		authDelay     time.Duration
		wantStatus    int    // 0 for 200
		wantCode      string // Connect error code, empty for success
	}{
		{name: "aggregate", method: pb.Weaviate_Aggregate_FullMethodName, writeTimeout: writeTimeout, wantTimeout: writeTimeout},
		{name: "search", method: pb.Weaviate_Search_FullMethodName, writeTimeout: writeTimeout, wantTimeout: writeTimeout},
		{
			name: "aggregate with a shorter client timeout", method: pb.Weaviate_Aggregate_FullMethodName,
			writeTimeout: writeTimeout, clientTimeout: time.Minute, wantTimeout: time.Minute,
		},
		{name: "other call", method: pb.Weaviate_TenantsGet_FullMethodName, writeTimeout: writeTimeout},
		{name: "aggregate without a write timeout", method: pb.Weaviate_Aggregate_FullMethodName},
		{
			name: "search with slow authentication", method: pb.Weaviate_Search_FullMethodName,
			writeTimeout: writeTimeout, wantTimeout: writeTimeout, authDelay: 300 * time.Millisecond,
		},
		{
			name: "aggregate with a client timeout and slow authentication", method: pb.Weaviate_Aggregate_FullMethodName,
			writeTimeout: writeTimeout, clientTimeout: time.Minute, wantTimeout: time.Minute, authDelay: 300 * time.Millisecond,
		},
		{
			name: "other call with a client timeout and slow authentication", method: pb.Weaviate_TenantsGet_FullMethodName,
			clientTimeout: time.Minute, wantTimeout: time.Minute, authDelay: 300 * time.Millisecond,
		},
		{
			name: "grpc-web call with a client timeout and slow authentication", method: pb.Weaviate_TenantsGet_FullMethodName,
			grpcWeb: true, clientTimeout: time.Minute, wantTimeout: time.Minute, authDelay: 300 * time.Millisecond,
		},
		{
			name: "client timeout ending during authentication", method: pb.Weaviate_Search_FullMethodName,
			writeTimeout: writeTimeout, clientTimeout: 100 * time.Millisecond, authDelay: 300 * time.Millisecond,
			wantStatus: http.StatusGatewayTimeout, wantCode: "deadline_exceeded",
		},
	}

	logger, _ := test.NewNullLogger()
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			svc := &deadlineRecorder{}
			grpcServer := grpc.NewServer()
			pb.RegisterWeaviateServer(grpcServer, svc)
			authHandler := auth.NewHandler(false, func(context.Context, string, []string) (*models.Principal, error) {
				time.Sleep(tt.authDelay)
				return &models.Principal{Username: "alice"}, nil
			})
			handler, err := newHandler(grpcServer, &state.State{
				Logger: logger,
				ServerConfig: &config.WeaviateConfig{Config: config.Config{
					AllowHosts: "*",
				}},
			}, &Tracker{}, authHandler)
			require.NoError(t, err)

			srv := httptest.NewUnstartedServer(Mount("/v1/grpc-web", handler, http.NotFoundHandler(), func() bool { return true }))
			srv.Config.WriteTimeout = tt.writeTimeout
			srv.Start()
			t.Cleanup(srv.Close)

			body := io.Reader(strings.NewReader("{}"))
			if tt.grpcWeb {
				body = bytes.NewReader(make([]byte, 5)) // one empty length-prefixed message
			}
			req, err := http.NewRequest(http.MethodPost, srv.URL+"/v1/grpc-web"+tt.method, body)
			require.NoError(t, err)
			req.Header.Set("Authorization", "Bearer key")
			timeoutMs := strconv.FormatInt(tt.clientTimeout.Milliseconds(), 10)
			switch {
			case tt.grpcWeb:
				req.Header.Set("Content-Type", "application/grpc-web+proto")
				if tt.clientTimeout > 0 {
					req.Header.Set("Grpc-Timeout", timeoutMs+"m")
				}
			default:
				req.Header.Set("Content-Type", "application/json")
				req.Header.Set("Connect-Protocol-Version", "1")
				if tt.clientTimeout > 0 {
					req.Header.Set("Connect-Timeout-Ms", timeoutMs)
				}
			}
			sent := time.Now()
			res, err := srv.Client().Do(req)
			require.NoError(t, err)
			defer res.Body.Close()
			resBody, err := io.ReadAll(res.Body)
			require.NoError(t, err)

			wantStatus := cmp.Or(tt.wantStatus, http.StatusOK)
			require.Equal(t, wantStatus, res.StatusCode, string(resBody))
			if tt.wantCode != "" {
				var connectErr struct {
					Code string `json:"code"`
				}
				require.NoError(t, json.Unmarshal(resBody, &connectErr), string(resBody))
				require.Equal(t, tt.wantCode, connectErr.Code)
				require.False(t, svc.hasDeadline, "the call must not reach the service")
				return
			}

			if tt.wantTimeout == 0 {
				require.False(t, svc.hasDeadline)
				return
			}
			require.True(t, svc.hasDeadline)
			assert.WithinRange(t, svc.deadline, sent.Add(tt.wantTimeout), time.Now().Add(tt.wantTimeout))
			if tt.authDelay > 0 {
				assert.Less(t, svc.deadline.Sub(sent), tt.wantTimeout+tt.authDelay/2, "authentication time must count against the deadline")
			}
		})
	}
}

func TestClientTimeout(t *testing.T) {
	connect := func(k, v string) http.Header {
		return http.Header{"Content-Type": {"application/json"}, k: {v}}
	}
	grpcWeb := func(k, v string) http.Header {
		return http.Header{"Content-Type": {"application/grpc-web+proto"}, k: {v}}
	}
	grpc := func(k, v string) http.Header {
		return http.Header{"Content-Type": {"application/grpc"}, k: {v}}
	}
	maxDur := time.Duration(math.MaxInt64)

	tests := []struct {
		name   string
		header http.Header
		want   time.Duration
		wantOK bool
	}{
		{name: "connect milliseconds", header: connect("Connect-Timeout-Ms", "1500"), want: 1500 * time.Millisecond, wantOK: true},
		{name: "connect zero", header: connect("Connect-Timeout-Ms", "0"), want: 0, wantOK: true},
		{name: "connect without content type", header: http.Header{"Connect-Timeout-Ms": {"20"}}, want: 20 * time.Millisecond, wantOK: true},
		{name: "grpc hours", header: grpc("Grpc-Timeout", "2H"), want: 2 * time.Hour, wantOK: true},
		{name: "grpc minutes", header: grpc("Grpc-Timeout", "3M"), want: 3 * time.Minute, wantOK: true},
		{name: "grpc seconds", header: grpc("Grpc-Timeout", "60S"), want: time.Minute, wantOK: true},
		{name: "grpc milliseconds", header: grpc("Grpc-Timeout", "250m"), want: 250 * time.Millisecond, wantOK: true},
		{name: "grpc microseconds", header: grpc("Grpc-Timeout", "7u"), want: 7 * time.Microsecond, wantOK: true},
		{name: "grpc nanoseconds", header: grpc("Grpc-Timeout", "9n"), want: 9 * time.Nanosecond, wantOK: true},
		{name: "grpc-web seconds", header: grpcWeb("Grpc-Timeout", "5S"), want: 5 * time.Second, wantOK: true},
		{name: "grpc eight digits", header: grpc("Grpc-Timeout", "12345678n"), want: 12345678 * time.Nanosecond, wantOK: true},
		{name: "grpc header ignored on a connect request", header: connect("Grpc-Timeout", "5S")},
		{name: "connect header ignored on a grpc request", header: grpc("Connect-Timeout-Ms", "5")},
		{name: "connect header ignored on a grpc-web request", header: grpcWeb("Connect-Timeout-Ms", "5")},
		{name: "absent on connect", header: http.Header{"Content-Type": {"application/json"}}},
		{name: "absent on grpc", header: http.Header{"Content-Type": {"application/grpc"}}},
		{name: "connect empty", header: connect("Connect-Timeout-Ms", "")},
		{name: "connect negative", header: connect("Connect-Timeout-Ms", "-1")},
		{name: "connect non-numeric", header: connect("Connect-Timeout-Ms", "5s")},
		{name: "connect beyond int64", header: connect("Connect-Timeout-Ms", "9223372036854775808")},
		{name: "grpc empty", header: grpc("Grpc-Timeout", "")},
		{name: "grpc unit only", header: grpc("Grpc-Timeout", "S")},
		{name: "grpc no unit", header: grpc("Grpc-Timeout", "10")},
		{name: "grpc unknown unit", header: grpc("Grpc-Timeout", "10s")},
		{name: "grpc nine digits", header: grpc("Grpc-Timeout", "123456789S")},
		{name: "grpc negative", header: grpc("Grpc-Timeout", "-1S")},
		{name: "grpc signed", header: grpc("Grpc-Timeout", "+1S")},
		{name: "grpc non-numeric", header: grpc("Grpc-Timeout", "abcS")},
		{name: "grpc digits after unit", header: grpc("Grpc-Timeout", "S10")},
		{name: "connect overflow clamps", header: connect("Connect-Timeout-Ms", "9223372036854775807"), want: maxDur, wantOK: true},
		{name: "grpc hours overflow clamps", header: grpc("Grpc-Timeout", "99999999H"), want: maxDur, wantOK: true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, ok := clientTimeout(tt.header)
			require.Equal(t, tt.wantOK, ok)
			require.Equal(t, tt.want, got)
		})
	}
}
