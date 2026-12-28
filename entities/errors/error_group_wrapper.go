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
	"context"
	"errors"
	"fmt"
	"os"
	"runtime"
	"sync"
	"sync/atomic"

	"github.com/sirupsen/logrus"

	entcfg "github.com/weaviate/weaviate/entities/config"
	entsentry "github.com/weaviate/weaviate/entities/sentry"
	"golang.org/x/sync/errgroup"
)

// ErrorGroupWrapper wraps errgroup.Group so a panic in a callback becomes its
// error.
type ErrorGroupWrapper struct {
	group          *errgroup.Group
	variables      []interface{}
	logger         logrus.FieldLogger
	recoverPanic   func(err *error, localVars ...interface{})
	panicsLock     sync.Mutex
	panics         []recoveredPanic
	routineCounter atomic.Int64
	includeStack   bool
	limitSet       int
}

// NewErrorGroupWrapper creates a new ErrorGroupWrapper.
func NewErrorGroupWrapper(logger logrus.FieldLogger, vars ...interface{}) *ErrorGroupWrapper {
	egw := &ErrorGroupWrapper{
		group:     new(errgroup.Group),
		variables: vars,
		logger:    logger,
	}
	egw.setRecoverPanic()

	if entcfg.Enabled(os.Getenv("LOG_STACK_TRACE_ON_ERROR_GROUP")) {
		egw.includeStack = true
	}
	return egw
}

// NewErrorGroupWithContextWrapper creates a new ErrorGroupWrapper
func NewErrorGroupWithContextWrapper(logger logrus.FieldLogger, ctx context.Context, vars ...interface{}) (*ErrorGroupWrapper, context.Context) {
	eg, ctx := errgroup.WithContext(ctx)
	egw := &ErrorGroupWrapper{
		group:     eg,
		variables: vars,
		logger:    logger,
	}
	egw.setRecoverPanic()

	if entcfg.Enabled(os.Getenv("LOG_STACK_TRACE_ON_ERROR_GROUP")) {
		egw.includeStack = true
	}

	return egw, ctx
}

// recoveredPanic is a panic the group recovered, with its call's localVars.
type recoveredPanic struct {
	err       error
	localVars []interface{}
}

// setRecoverPanic builds the recovery every method defers around its callback.
// It reads DISABLE_RECOVERY_ON_PANIC once here. GoWrapper reads it per panic.
func (egw *ErrorGroupWrapper) setRecoverPanic() {
	if entcfg.Enabled(os.Getenv("DISABLE_RECOVERY_ON_PANIC")) {
		egw.recoverPanic = func(*error, ...interface{}) {}
		return
	}
	egw.recoverPanic = func(err *error, localVars ...interface{}) {
		// recover() only works when called directly by the deferred func, so it
		// can't move into reportPanic.
		if r := recover(); r != nil {
			// The panic becomes the goroutine's error, so errgroup's errOnce records it
			// and cancels with it. It therefore outranks every error a sibling returns
			// afterwards, including the context.Canceled that cancellation produces.
			*err = reportPanic(r, egw.logger, localVars, egw.variables)

			// Recorded as well as returned: Wait carries one goroutine's error, so
			// WaitAndCollect is the only route out for every other panic.
			egw.panicsLock.Lock()
			egw.panics = append(egw.panics, recoveredPanic{err: *err, localVars: localVars})
			egw.panicsLock.Unlock()
		}
	}
}

// reportPanic logs a recovered panic and returns it as an error.
func reportPanic(r any, logger logrus.FieldLogger, localVars, groupVars []interface{}) error {
	entsentry.Recover(r)
	fields := logrus.Fields{"panic": r}
	// rendered up front: a value JSON can't marshal would drop the whole line
	if len(localVars) > 0 {
		fields["local_vars"] = varStrings(localVars...)
	}
	if len(groupVars) > 0 {
		fields["group_vars"] = varStrings(groupVars...)
	}
	logger.WithFields(fields).Errorf("Recovered from panic: %v", r)
	PrintStack(logger)
	return &PanicError{Value: r, LocalVars: localVars, GroupVars: groupVars}
}

// PanicError is a recovered panic. Its message names only the panic; the vars
// given to the recovery are shown only by a caller that opts in.
type PanicError struct {
	Value     any
	LocalVars []interface{}
	GroupVars []interface{}
}

func (e *PanicError) Error() string {
	return fmt.Sprintf("panic occurred: %v", e.Value)
}

// Unwrap keeps a panic carrying an error matchable. A nil deref panics with a
// runtime.Error.
func (e *PanicError) Unwrap() error {
	err, _ := e.Value.(error)
	return err
}

// WithPanicLocalVars appends the local vars of a PanicError in err's chain to
// err's message. They reach whoever reads the error, so opt in only where every
// var below is small and safe to show.
func WithPanicLocalVars(err error) error {
	var panicErr *PanicError
	if !errors.As(err, &panicErr) || len(panicErr.LocalVars) == 0 {
		return err
	}
	return fmt.Errorf("%w %v", err, panicErr.LocalVars)
}

// RunRecovered runs f on the calling goroutine, converting a panic into the
// same error ErrorGroupWrapper.Go produces, so inline and grouped work report
// panics identically. DISABLE_RECOVERY_ON_PANIC lets the panic reach the runtime.
//
// The environment is read per call, not cached: a test that sets the variable
// for itself needs the next call to see it, and caching the first read would
// silently ignore the setting depending on what ran before.
func RunRecovered(logger logrus.FieldLogger, f func() error, localVars ...interface{}) (err error) {
	if entcfg.Enabled(os.Getenv("DISABLE_RECOVERY_ON_PANIC")) {
		return f()
	}
	defer func() {
		if r := recover(); r != nil {
			err = reportPanic(r, logger, localVars, nil)
		}
	}()
	return f()
}

// withRecovery wraps f so every method that runs a callback shares one recovery.
func (egw *ErrorGroupWrapper) withRecovery(f func() error, localVars ...interface{}) func() error {
	return func() (err error) {
		defer egw.recoverPanic(&err, localVars...)
		return f()
	}
}

// Go runs f in a new goroutine, where a panic becomes f's error. Wait reports
// it unless another goroutine errored first. WaitAndCollect always does.
func (egw *ErrorGroupWrapper) Go(f func() error, localVars ...interface{}) {
	egw.group.Go(egw.withRecovery(f, localVars...))
	egw.routineCounter.Add(1)
}

// TryGo reports whether f started. It does not run f when the group's limit is
// saturated, so a caller that ignores the result drops the work.
func (egw *ErrorGroupWrapper) TryGo(f func() error, localVars ...interface{}) bool {
	started := egw.group.TryGo(egw.withRecovery(f, localVars...))
	if started {
		egw.routineCounter.Add(1)
	}
	return started
}

// RunRecovered runs f on the calling goroutine, not a new one, and returns its
// error or a recovered panic; Wait reports neither. Unlike the package-level
// RunRecovered, the panic is also recorded for WaitAndCollect.
func (egw *ErrorGroupWrapper) RunRecovered(f func() error, localVars ...interface{}) error {
	return egw.withRecovery(f, localVars...)()
}

// SetLimit sets the group's goroutine limit. Wait logs it next to jobs_count.
func (egw *ErrorGroupWrapper) SetLimit(limit int) {
	egw.group.SetLimit(limit)
	egw.limitSet = limit
}

// Wait waits for all goroutines to finish and returns the first non-nil error,
// which includes a recovered panic.
func (egw *ErrorGroupWrapper) Wait() error {
	count := egw.routineCounter.Load()
	logBase := egw.logger.WithFields(logrus.Fields{
		"action":     "error_group_wait_initiated",
		"jobs_count": count,
		"limit":      egw.limitSet,
	})

	if egw.includeStack {
		stackBuf := make([]byte, 4096)
		n := runtime.Stack(stackBuf, false)
		stackBuf = stackBuf[:n]

		logBase = logBase.WithField("stack", string(stackBuf))
	}

	logBase.Debugf("Waiting for %d jobs to finish with limit %d", count, egw.limitSet)

	return egw.group.Wait()
}

// recoveredPanics returns every panic the group recovered, including ones Wait
// does not report. Call it after Wait, once every goroutine has recorded.
func (egw *ErrorGroupWrapper) recoveredPanics() []recoveredPanic {
	egw.panicsLock.Lock()
	defer egw.panicsLock.Unlock()
	return append([]recoveredPanic(nil), egw.panics...)
}

// varStrings renders each value with fmt.Sprint for WaitAndCollect's callback.
func varStrings(vars ...interface{}) []string {
	rendered := make([]string, 0, len(vars))
	for _, v := range vars {
		rendered = append(rendered, fmt.Sprint(v))
	}
	return rendered
}

// WaitAndCollect hands every recovered panic to collect, with the localVars of
// the call that raised it, and returns Wait's error. Panics are kept, so a
// second call re-hands them. A panic in collect is not recovered.
func (egw *ErrorGroupWrapper) WaitAndCollect(collect func(err error, groups ...string)) error {
	err := egw.Wait()
	if collect == nil {
		return err
	}
	for _, p := range egw.recoveredPanics() {
		collect(p.err, varStrings(p.localVars...)...)
	}
	return err
}
