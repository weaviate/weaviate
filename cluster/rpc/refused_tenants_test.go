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
	"errors"
	"fmt"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
	"google.golang.org/genproto/googleapis/rpc/errdetails"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"

	"github.com/weaviate/weaviate/cluster/schema"
	entSchema "github.com/weaviate/weaviate/entities/schema"
	"github.com/weaviate/weaviate/usecases/namespaces"
)

// The refused names, lost with the status text alone, survive the forward from the leader.
func TestFromRPCError_RefusedTenantsRoundTrip(t *testing.T) {
	refuse := func(names ...string) *entSchema.RefusedTenantsError {
		conflicts := map[string]error{}
		for _, n := range names {
			conflicts[n] = fmt.Errorf("conflict for tenant %q", n)
		}
		return schema.RefuseTenants(names, conflicts)
	}
	tests := []struct {
		name    string
		send    error
		wantMsg string // the status message on the wire
	}{
		{
			name:    "refused tenants keep request order",
			send:    refuse("BOB", "alice", "Carol"),
			wantMsg: `bad request: conflict for tenant "BOB", and 2 more`,
		},
		{name: "one refused tenant", send: refuse("alice"), wantMsg: `bad request: conflict for tenant "alice"`},
		{
			name:    "refused tenants past the cap are counted",
			send:    refuse(tenantNames(10_002, "t")...),
			wantMsg: `bad request: conflict for tenant "t0", and 10001 more`,
		},
		{
			name:    "bad request naming no tenant",
			send:    fmt.Errorf("%w: no tenant names given", schema.ErrBadRequest),
			wantMsg: "bad request: no tenant names given",
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			wire := toRPCError(tc.send)
			st, ok := status.FromError(wire)
			require.True(t, ok)
			require.Equal(t, tc.wantMsg, st.Message(), "each reason must cross the wire once, not also in the message")

			parsed := fromRPCError(wire)
			require.ErrorIs(t, parsed, schema.ErrBadRequest)
			require.ErrorIs(t, parsed, namespaces.ErrBadRequest)
			full := errors.Join(status.Error(codes.InvalidArgument, tc.send.Error()), namespaces.ErrBadRequest, schema.ErrBadRequest)
			require.Equal(t, full.Error(), parsed.Error(), "the follower must show the leader's full message")
			var sent, refused *entSchema.RefusedTenantsError
			if !errors.As(tc.send, &sent) {
				require.False(t, errors.As(parsed, &refused))
				return
			}
			require.ErrorAs(t, parsed, &refused)
			require.Equal(t, sent.Refused, refused.Refused)
			require.Equal(t, sent.Omitted, refused.Omitted)
		})
	}
}

// A refusal of many longest-possible names must fit gRPC's default 16 MiB status limit.
func TestRefusedTenantsStatus_FitsTheStatusLimit(t *testing.T) {
	names := tenantNames(50_000, strings.Repeat("x", 58))
	conflicts := make(map[string]error, len(names))
	for _, n := range names {
		conflicts[n] = schema.TenantCaseConflictError("SomeCollection", n)
	}
	st, ok := status.FromError(toRPCError(schema.RefuseTenants(names, conflicts)))
	require.True(t, ok)
	require.Less(t, proto.Size(st.Proto())*4/3, 4<<20, "the base64 status trailer stays well under 16 MiB")
}

func tenantNames(n int, prefix string) []string {
	names := make([]string, n)
	for i := range names {
		names[i] = fmt.Sprintf("%s%d", prefix, i)
	}
	return names
}

// A BadRequest detail without the refused-tenants reason is some other error, not names to skip.
func TestRefusedTenants_OnlyTaggedDetails(t *testing.T) {
	violations := &errdetails.BadRequest{FieldViolations: []*errdetails.BadRequest_FieldViolation{{Field: "alice", Description: "refused"}}}
	tests := []struct {
		name    string
		details []*errdetails.ErrorInfo
		want    bool
	}{
		{name: "tagged", details: []*errdetails.ErrorInfo{{Reason: refusedTenantsReason}}, want: true},
		{name: "untagged"},
		{name: "another reason", details: []*errdetails.ErrorInfo{{Reason: "SOMETHING_ELSE"}}},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			st := status.New(codes.InvalidArgument, "bad request: refused")
			for _, info := range tc.details {
				var err error
				st, err = st.WithDetails(info)
				require.NoError(t, err)
			}
			st, err := st.WithDetails(violations)
			require.NoError(t, err)
			require.Equal(t, tc.want, refusedTenants(st) != nil)
		})
	}
}
