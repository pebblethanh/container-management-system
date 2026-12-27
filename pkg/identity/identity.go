// Package identity carries who a request acts for, from the gateway to the
// service that enforces ownership.
package identity

import (
	"context"

	"github.com/google/uuid"
)

// Role decides what a caller may see and do.
type Role string

// Roles. System is used by services acting on their own behalf.
const (
	Developer Role = "developer"
	Operator  Role = "operator"
	System    Role = "system"
)

// Caller is the authenticated principal of a request.
type Caller struct {
	UserID uuid.UUID
	Role   Role
}

// CanAccess reports whether the caller may see or change something owned by owner.
func (c Caller) CanAccess(owner uuid.UUID) bool {
	return c.Role == Operator || c.Role == System || (c.Role == Developer && c.UserID == owner)
}

type key struct{}

// With attaches the caller to ctx.
func With(ctx context.Context, c Caller) context.Context { return context.WithValue(ctx, key{}, c) }

// From returns the caller in ctx. The zero Caller can access nothing.
func From(ctx context.Context) Caller {
	c, _ := ctx.Value(key{}).(Caller)
	return c
}
