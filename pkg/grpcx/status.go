package grpcx

import (
	"context"
	"errors"

	"google.golang.org/genproto/googleapis/rpc/errdetails"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/frozenlake208/container-management-system/pkg/apperr"
)

var toCode = map[apperr.Kind]codes.Code{
	apperr.KindInternal:        codes.Internal,
	apperr.KindInvalid:         codes.InvalidArgument,
	apperr.KindNotFound:        codes.NotFound,
	apperr.KindConflict:        codes.FailedPrecondition,
	apperr.KindUnauthenticated: codes.Unauthenticated,
	apperr.KindForbidden:       codes.PermissionDenied,
	apperr.KindUnprocessable:   codes.Aborted,
	apperr.KindUnavailable:     codes.Unavailable,
}

const errorDomain = "cms"

// ToStatus converts a use-case error to a gRPC status. Untyped errors become
// Internal with no detail, so nothing internal leaks to a client.
func ToStatus(err error) error {
	if err == nil {
		return nil
	}
	if _, ok := status.FromError(err); ok {
		return err
	}
	if errors.Is(err, context.Canceled) {
		return status.Error(codes.Canceled, "canceled")
	}
	if errors.Is(err, context.DeadlineExceeded) {
		return status.Error(codes.DeadlineExceeded, "deadline exceeded")
	}
	e := apperr.From(err)
	st, derr := status.New(toCode[e.Kind], e.Detail).WithDetails(&errdetails.ErrorInfo{
		Reason: e.Reason, Domain: errorDomain, Metadata: map[string]string{"field": e.Field},
	})
	if derr != nil {
		return status.Error(toCode[e.Kind], e.Detail)
	}
	return st.Err()
}

// FromStatus is the inverse of ToStatus, used by clients.
func FromStatus(err error) *apperr.Error {
	st, _ := status.FromError(err)
	out := apperr.New(apperr.KindInternal, "INTERNAL", "internal error")
	for k, c := range toCode {
		if c == st.Code() && c != codes.Internal {
			out = apperr.New(k, st.Code().String(), st.Message())
		}
	}
	if st.Code() == codes.DeadlineExceeded || st.Code() == codes.Unavailable {
		// The message names internal addresses; do not pass it on.
		out = apperr.New(apperr.KindUnavailable, "UNAVAILABLE", "a backend service is unavailable; try again")
	}
	for _, d := range st.Details() {
		if info, ok := d.(*errdetails.ErrorInfo); ok && info.Domain == errorDomain {
			out.Reason, out.Field, out.Detail = info.Reason, info.Metadata["field"], st.Message()
		}
	}
	return out
}
