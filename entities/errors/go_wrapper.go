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

package errors

import (
	"os"

	entcfg "github.com/weaviate/weaviate/entities/config"

	"github.com/sirupsen/logrus"
)

// GoWrapper runs f on a new goroutine, logging its panic with localVars.
func GoWrapper(f func(), logger logrus.FieldLogger, localVars ...interface{}) {
	go func() {
		defer func() {
			if !entcfg.Enabled(os.Getenv("DISABLE_RECOVERY_ON_PANIC")) {
				if r := recover(); r != nil {
					_ = reportPanic(r, logger, localVars, nil)
				}
			}
		}()
		f()
	}()
}

// GoWrapperWithErrorCh runs f on a new goroutine and sends its panic, or nil,
// on the returned channel. localVars are reported as RunRecovered reports them.
func GoWrapperWithErrorCh(f func(), logger logrus.FieldLogger, localVars ...interface{}) chan error {
	errChan := make(chan error, 1)
	go func() {
		defer func() {
			if !entcfg.Enabled(os.Getenv("DISABLE_RECOVERY_ON_PANIC")) {
				if r := recover(); r != nil {
					errChan <- reportPanic(r, logger, localVars, nil)
				}
			}
		}()
		f()
		errChan <- nil
	}()
	return errChan
}

// GoWrapperWithBlock runs f as GoWrapperWithErrorCh does and waits for it.
func GoWrapperWithBlock(f func(), logger logrus.FieldLogger, localVars ...interface{}) error {
	return <-GoWrapperWithErrorCh(f, logger, localVars...)
}
