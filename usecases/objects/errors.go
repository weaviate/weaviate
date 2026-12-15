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

package objects

import (
	"errors"
	"fmt"

	"github.com/weaviate/weaviate/entities/storagestate"
	autherrs "github.com/weaviate/weaviate/usecases/auth/authorization/errors"
)

// objects status code
const (
	StatusForbidden           = 403
	StatusBadRequest          = 400
	StatusNotFound            = 404
	StatusUnprocessableEntity = 422
	StatusGone                = 410
	StatusTooManyRequests     = 429
	StatusInternalServerError = 500
)

type Error struct {
	Msg  string
	Code int
	Err  error
}

// Error implements error interface
func (e *Error) Error() string {
	return fmt.Sprintf("msg:%s code:%v err:%v", e.Msg, e.Code, e.Err)
}

// Unwrap underlying error
func (e *Error) Unwrap() error {
	return e.Err
}

func (e *Error) NotFound() bool {
	return e.Code == StatusNotFound
}

func (e *Error) Forbidden() bool {
	return e.Code == StatusForbidden
}

func (e *Error) BadRequest() bool {
	return e.Code == StatusBadRequest
}

func (e *Error) UnprocessableEntity() bool {
	return e.Code == StatusUnprocessableEntity
}

func (e *Error) Gone() bool {
	return e.Code == StatusGone
}

// ErrInvalidUserInput indicates a client-side error
type ErrInvalidUserInput struct {
	msg string
}

func (e ErrInvalidUserInput) Error() string {
	return e.msg
}

// NewErrInvalidUserInput with Errorf signature
func NewErrInvalidUserInput(format string, args ...interface{}) ErrInvalidUserInput {
	return ErrInvalidUserInput{msg: fmt.Sprintf(format, args...)}
}

// userInputOrForbidden returns a resolver error that is a Forbidden unchanged,
// so the caller answers 403, and wraps any other in ErrInvalidUserInput.
func userInputOrForbidden(err error) error {
	if errors.As(err, &autherrs.Forbidden{}) {
		return err
	}
	return NewErrInvalidUserInput("%v", err)
}

// forbiddenOrUnprocessable maps a resolver or authorizer error to 403 for an
// autherrs.Forbidden and to 422 otherwise. It cannot test the namespace sentinel
// instead, because usecases/namespaces imports this package.
func forbiddenOrUnprocessable(err error) *Error {
	if errors.As(err, &autherrs.Forbidden{}) {
		return &Error{err.Error(), StatusForbidden, err}
	}
	return &Error{err.Error(), StatusUnprocessableEntity, err}
}

// isReadOnlyError reports whether err says the shard cannot take writes right
// now, such as a shard that ran out of disk. That is a state of the store and
// not a fault in the request, so it maps to 422 rather than 500.
func isReadOnlyError(err error) bool {
	return errors.Is(err, storagestate.ErrStatusReadOnly)
}

// ErrInternal indicates something went wrong during processing
type ErrInternal struct {
	msg string
	err error
}

func (e ErrInternal) Error() string {
	return e.msg
}

// Unwrap returns the formatted error, through which every cause the format
// wrapped with %w stays reachable for errors.Is/As. It is never nil, so it
// cannot be used to probe whether there was a cause at all.
func (e ErrInternal) Unwrap() error {
	return e.err
}

// NewErrInternal with Errorf signature. Operands formatted with %w stay
// reachable through Unwrap; %v flattens them to text.
func NewErrInternal(format string, args ...interface{}) ErrInternal {
	formatted := fmt.Errorf(format, args...)
	return ErrInternal{msg: formatted.Error(), err: formatted}
}

// ErrNotFound indicates the desired resource doesn't exist
type ErrNotFound struct {
	msg string
}

func (e ErrNotFound) Error() string {
	return e.msg
}

// NewErrNotFound with Errorf signature
func NewErrNotFound(format string, args ...interface{}) ErrNotFound {
	return ErrNotFound{msg: fmt.Sprintf(format, args...)}
}

// ErrEndpointGone marks an operation that is no longer available in the
// current cluster configuration. The REST layer maps this to HTTP 410.
type ErrEndpointGone struct {
	msg string
}

func (e ErrEndpointGone) Error() string {
	return e.msg
}

func NewErrEndpointGone(format string, args ...interface{}) ErrEndpointGone {
	return ErrEndpointGone{msg: fmt.Sprintf(format, args...)}
}

type ErrMultiTenancy struct {
	err error
}

func (e ErrMultiTenancy) Error() string {
	return e.err.Error()
}

func (e ErrMultiTenancy) Unwrap() error {
	return e.err
}

// NewErrMultiTenancy with error signature
func NewErrMultiTenancy(err error) ErrMultiTenancy {
	return ErrMultiTenancy{err}
}

// This error is thrown by the replication logic when an object has either:
//
// 1. been deleted locally but exists remotely
//
// 2. been deleted remotely but exists locally
//
// signifying that the current operation is happening simultaneously to another operation
// on the same replicated resource.
//
// This error is used to bubble up the error from the replication logic so that it can be handled
// depending on the context of the higher level operation.
//
// This was introduced originally to handle
// cases where concurrent delete_many and single_patch operations were happening on the same object
// across multiple replicas. The read repair of the patch method would fail with a 500 conflict error
// if the delete operation was not propagated to all replicas before the patch operation was attempted.
// By using this error and handling it in func (m *Manager) MergeObject, any patch updates will assume that
// the object has been deleted everywhere, despite it only being deleted in one place, and will therefore
// return a 404 not found error.
type ErrDirtyReadOfDeletedObject struct {
	err error
}

func (e ErrDirtyReadOfDeletedObject) Error() string {
	return e.err.Error()
}

func (e ErrDirtyReadOfDeletedObject) Unwrap() error {
	return e.err
}

// It depends on the order of operations
//
// Created -> Deleted    => It is safe in this case to propagate deletion to all replicas
// Created -> Deleted -> Created => propagating deletion will result in data lost
//
// Updated -> Deleted => It is safe in this case to propagate deletion to all replicas
// Updated -> Deleted -> Updated => It is also safe in this case since updating a deleted object makes no logical sense
func NewErrDirtyReadOfDeletedObject(err error) ErrDirtyReadOfDeletedObject {
	return ErrDirtyReadOfDeletedObject{err}
}

type ErrDirtyWriteOfDeletedObject struct {
	err error
}

func (e ErrDirtyWriteOfDeletedObject) Error() string {
	return e.err.Error()
}

func (e ErrDirtyWriteOfDeletedObject) Unwrap() error {
	return e.err
}

func NewErrDirtyWriteOfDeletedObject(err error) ErrDirtyWriteOfDeletedObject {
	return ErrDirtyWriteOfDeletedObject{err}
}
