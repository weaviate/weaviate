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

package rpc

import (
	"fmt"
	"strconv"

	"google.golang.org/genproto/googleapis/rpc/errdetails"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	clusterSchema "github.com/weaviate/weaviate/cluster/schema"
	entSchema "github.com/weaviate/weaviate/entities/schema"
)

// refusedTenantsReason marks a status whose BadRequest field violations are the refused tenants.
const refusedTenantsReason = "TENANTS_REFUSED"

// omittedKey names the ErrorInfo metadata counting refused names past the violations.
const omittedKey = "omitted"

// refusedTenantsStatus carries the refused names as field violations, so the forwarding
// node can retry the rest of the request. The message only summarizes the reasons, so
// each crosses once, because gRPC caps the size of the whole status.
func refusedTenantsStatus(refused *entSchema.RefusedTenantsError, err error) error {
	summary := fmt.Sprintf("%v: %s", clusterSchema.ErrBadRequest, refused.Refused[0].Reason)
	if more := len(refused.Refused) - 1 + refused.Omitted; more > 0 {
		summary = fmt.Sprintf("%s, and %d more", summary, more)
	}
	br := &errdetails.BadRequest{FieldViolations: make([]*errdetails.BadRequest_FieldViolation, len(refused.Refused))}
	for i, r := range refused.Refused {
		br.FieldViolations[i] = &errdetails.BadRequest_FieldViolation{Field: r.Name, Description: r.Reason}
	}
	info := &errdetails.ErrorInfo{Reason: refusedTenantsReason}
	if refused.Omitted > 0 {
		info.Metadata = map[string]string{omittedKey: strconv.Itoa(refused.Omitted)}
	}
	st, derr := status.New(codes.InvalidArgument, summary).WithDetails(info, br)
	if derr != nil {
		return status.Error(codes.InvalidArgument, err.Error())
	}
	return st.Err()
}

// refusedTenants rebuilds the refusal refusedTenantsStatus put on st, carrying the leader's
// full message as a status error, or returns nil.
func refusedTenants(st *status.Status) *entSchema.RefusedTenantsError {
	var tagged bool
	var omitted int
	var br *errdetails.BadRequest
	for _, d := range st.Details() {
		switch d := d.(type) {
		case *errdetails.ErrorInfo:
			if d.GetReason() == refusedTenantsReason {
				tagged = true
				omitted, _ = strconv.Atoi(d.GetMetadata()[omittedKey])
			}
		case *errdetails.BadRequest:
			br = d
		}
	}
	if !tagged || len(br.GetFieldViolations()) == 0 {
		return nil
	}

	list := make([]entSchema.RefusedTenant, len(br.GetFieldViolations()))
	for i, v := range br.GetFieldViolations() {
		list[i] = entSchema.RefusedTenant{Name: v.GetField(), Reason: v.GetDescription()}
	}
	refused := clusterSchema.NewRefusedTenantsError(list, omitted)
	refused.Err = status.Error(codes.InvalidArgument, refused.Error())
	return refused
}
