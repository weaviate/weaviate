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

package storagestate

import (
	"errors"
	"fmt"
)

const (
	StatusReadOnly    Status = "READONLY"
	StatusIndexing    Status = "INDEXING"
	StatusLoading     Status = "LOADING"
	StatusLazyLoading Status = "LAZY_LOADING"
	StatusReady       Status = "READY"
	StatusShutdown    Status = "SHUTDOWN"
	StatusUnavailable Status = "UNAVAILABLE"
	StatusRecovering  Status = "RECOVERING"
)

// readOnlyError carries the reason a store is read-only while still matching
// ErrStatusReadOnly through errors.Is, so callers can tell an expected state
// from a real failure without matching on the message.
type readOnlyError struct {
	reason string
}

func (e *readOnlyError) Error() string {
	return fmt.Sprintf("store is read-only due to: %v", e.reason)
}

func (e *readOnlyError) Unwrap() error {
	return ErrStatusReadOnly
}

var ErrStatusReadOnlyWithReason = func(reason string) error {
	return &readOnlyError{reason: reason}
}

var (
	ErrStatusReadOnly = errors.New("store is read-only")
	ErrInvalidStatus  = errors.New("invalid storage status")
)

type Status string

func (s Status) String() string {
	return string(s)
}

func ValidateStatus(in string) (status Status, err error) {
	switch in {
	case string(StatusReadOnly):
		status = StatusReadOnly
	case string(StatusIndexing):
		status = StatusIndexing
	case string(StatusReady):
		status = StatusReady
	case string(StatusShutdown):
		status = StatusShutdown
	default:
		err = ErrInvalidStatus
	}

	return status, err
}
