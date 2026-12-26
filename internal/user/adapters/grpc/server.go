// Package grpc serves user-service's API.
package grpc

import (
	"context"

	"github.com/google/uuid"
	"google.golang.org/grpc"
	"google.golang.org/protobuf/types/known/timestamppb"

	userv1 "github.com/frozenlake208/container-management-system/api/gen/cms/user/v1"
	"github.com/frozenlake208/container-management-system/internal/user/app"
	"github.com/frozenlake208/container-management-system/internal/user/domain"
	"github.com/frozenlake208/container-management-system/pkg/apperr"
	"github.com/frozenlake208/container-management-system/pkg/identity"
)

// Server adapts the use cases to gRPC.
type Server struct {
	userv1.UnimplementedUserServiceServer
	svc *app.Service
}

// Register adds the service to srv.
func Register(srv *grpc.Server, svc *app.Service) {
	userv1.RegisterUserServiceServer(srv, &Server{svc: svc})
}

func parseID(field, s string) (uuid.UUID, error) {
	id, err := uuid.Parse(s)
	if err != nil {
		return id, apperr.Invalid(field, "must be a UUID")
	}
	return id, nil
}

func quotaToProto(q domain.Quota) *userv1.Quota {
	return &userv1.Quota{MaxContainers: int32(q.MaxContainers), MaxCpuMillis: int32(q.MaxCPUMillis), MaxMemoryMib: int32(q.MaxMemoryMiB)} //nolint:gosec // bounded by Quota.Validate
}

func quotaFromProto(q *userv1.Quota) *domain.Quota {
	if q == nil {
		return nil
	}
	return &domain.Quota{MaxContainers: int(q.MaxContainers), MaxCPUMillis: int(q.MaxCpuMillis), MaxMemoryMiB: int(q.MaxMemoryMib)}
}

func usageToProto(u domain.Usage) *userv1.Usage {
	return &userv1.Usage{Containers: int32(u.Containers), CpuMillis: int32(u.CPUMillis), MemoryMib: int32(u.MemoryMiB)} //nolint:gosec // within an int32 quota
}

// Authenticate implements the RPC.
func (s *Server) Authenticate(ctx context.Context, r *userv1.AuthenticateRequest) (*userv1.AuthenticateResponse, error) {
	p, err := s.svc.Authenticate(ctx, r.KeyHash)
	if err != nil {
		return nil, err
	}
	return &userv1.AuthenticateResponse{UserId: p.User.ID.String(), Role: string(p.User.Role), KeyId: p.KeyID.String()}, nil
}

// CreateUser implements the RPC.
func (s *Server) CreateUser(ctx context.Context, r *userv1.CreateUserRequest) (*userv1.CreateUserResponse, error) {
	a, err := s.svc.CreateUser(ctx, identity.From(ctx), r.Email, identity.Role(r.Role), quotaFromProto(r.Quota))
	if err != nil {
		return nil, err
	}
	return &userv1.CreateUserResponse{
		User:  &userv1.User{Id: a.User.ID.String(), Email: a.User.Email, Role: string(a.User.Role), CreatedAt: timestamppb.New(a.User.CreatedAt)},
		Key:   &userv1.APIKey{Id: a.Key.ID.String(), Prefix: a.Key.Prefix, Secret: a.Plaintext},
		Quota: quotaToProto(a.Quota),
	}, nil
}

// CreateAPIKey implements the RPC.
func (s *Server) CreateAPIKey(ctx context.Context, r *userv1.CreateAPIKeyRequest) (*userv1.CreateAPIKeyResponse, error) {
	user, err := parseID("user_id", r.UserId)
	if err != nil {
		return nil, err
	}
	k, plaintext, err := s.svc.CreateAPIKey(ctx, identity.From(ctx), user)
	if err != nil {
		return nil, err
	}
	return &userv1.CreateAPIKeyResponse{Key: &userv1.APIKey{Id: k.ID.String(), Prefix: k.Prefix, Secret: plaintext}}, nil
}

// RevokeAPIKey implements the RPC.
func (s *Server) RevokeAPIKey(ctx context.Context, r *userv1.RevokeAPIKeyRequest) (*userv1.RevokeAPIKeyResponse, error) {
	user, err := parseID("user_id", r.UserId)
	if err != nil {
		return nil, err
	}
	key, err := parseID("key_id", r.KeyId)
	if err != nil {
		return nil, err
	}
	return &userv1.RevokeAPIKeyResponse{}, s.svc.RevokeAPIKey(ctx, identity.From(ctx), user, key)
}

// GetQuota implements the RPC.
func (s *Server) GetQuota(ctx context.Context, r *userv1.GetQuotaRequest) (*userv1.GetQuotaResponse, error) {
	user, err := parseID("user_id", r.UserId)
	if err != nil {
		return nil, err
	}
	q, u, err := s.svc.Quota(ctx, identity.From(ctx), user)
	if err != nil {
		return nil, err
	}
	return &userv1.GetQuotaResponse{Quota: quotaToProto(q), Usage: usageToProto(u)}, nil
}

// SetQuota implements the RPC.
func (s *Server) SetQuota(ctx context.Context, r *userv1.SetQuotaRequest) (*userv1.SetQuotaResponse, error) {
	user, err := parseID("user_id", r.UserId)
	if err != nil {
		return nil, err
	}
	quota := quotaFromProto(r.Quota)
	if quota == nil {
		return nil, apperr.Invalid("quota", "is required")
	}
	q, u, err := s.svc.SetQuota(ctx, identity.From(ctx), user, *quota)
	if err != nil {
		return nil, err
	}
	return &userv1.SetQuotaResponse{Quota: quotaToProto(q), Usage: usageToProto(u)}, nil
}
