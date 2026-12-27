// Package apperr holds the typed error every domain package builds its errors
// from. Adapters map a Kind to a gRPC or HTTP code; Reason is a stable,
// machine-readable code such as QUOTA_EXCEEDED.
//
// It imports only the standard library, so domain packages may use it.
package apperr

import (
	"errors"
	"fmt"
)

// Kind classifies an error by how a caller should react to it.
type Kind int

// The kinds of error a use case can return.
const (
	KindInternal Kind = iota
	KindInvalid
	KindNotFound
	KindConflict
	KindUnauthenticated
	KindForbidden
	KindUnprocessable
	KindUnavailable
)

// Error is a typed application error.
type Error struct {
	Kind   Kind
	Reason string
	Detail string
	// Field names the offending input field for KindInvalid errors.
	Field string
}

// New returns a sentinel-style error. Compare with errors.Is, which matches on Reason.
func New(kind Kind, reason, detail string) *Error {
	return &Error{Kind: kind, Reason: reason, Detail: detail}
}

// Invalid reports a bad input field.
func Invalid(field, format string, args ...any) *Error {
	return &Error{Kind: KindInvalid, Reason: "VALIDATION", Field: field, Detail: fmt.Sprintf(format, args...)}
}

// Error implements error.
func (e *Error) Error() string {
	if e.Field != "" {
		return fmt.Sprintf("%s: %s: %s", e.Reason, e.Field, e.Detail)
	}
	return fmt.Sprintf("%s: %s", e.Reason, e.Detail)
}

// Is matches any *Error with the same Reason, so a sentinel still matches
// after WithDetail.
func (e *Error) Is(target error) bool {
	var t *Error
	return errors.As(target, &t) && t.Reason == e.Reason
}

// WithDetail returns a copy carrying a more specific message.
func (e *Error) WithDetail(format string, args ...any) *Error {
	c := *e
	c.Detail = fmt.Sprintf(format, args...)
	return &c
}

// From extracts the *Error in err's chain, or wraps err as an internal error
// whose detail is safe to show to a client.
func From(err error) *Error {
	var e *Error
	if errors.As(err, &e) {
		return e
	}
	return New(KindInternal, "INTERNAL", "internal error")
}
