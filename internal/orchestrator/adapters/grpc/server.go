// Package grpc serves the orchestrator's API.
package grpc

import (
	"context"

	"github.com/google/uuid"
	"google.golang.org/grpc"
	"google.golang.org/protobuf/types/known/timestamppb"

	orchestratorv1 "github.com/frozenlake208/container-management-system/api/gen/cms/orchestrator/v1"
	"github.com/frozenlake208/container-management-system/internal/orchestrator/app"
	"github.com/frozenlake208/container-management-system/pkg/apperr"
	"github.com/frozenlake208/container-management-system/pkg/contracts"
	"github.com/frozenlake208/container-management-system/pkg/identity"
)

// Server adapts the use cases to gRPC.
type Server struct {
	orchestratorv1.UnimplementedOrchestratorServiceServer
	svc *app.Service
}

// Register adds the service to srv.
func Register(srv *grpc.Server, svc *app.Service) {
	orchestratorv1.RegisterOrchestratorServiceServer(srv, &Server{svc: svc})
}

func toIdempotency(i *orchestratorv1.Idempotency) *app.Idempotency {
	if i.GetKey() == "" {
		return nil
	}
	return &app.Idempotency{Key: i.Key, Hash: i.RequestHash}
}

func toProto(s app.Started) *orchestratorv1.StartSagaResponse {
	return &orchestratorv1.StartSagaResponse{SagaId: s.SagaID.String(), ContainerId: s.ContainerID.String(), Replayed: s.Replayed}
}

// StartCreate implements the RPC.
func (s *Server) StartCreate(ctx context.Context, r *orchestratorv1.StartCreateRequest) (*orchestratorv1.StartSagaResponse, error) {
	in := r.GetSpec()
	spec := contracts.ContainerSpec{
		Name: in.GetName(), Image: in.GetImage(), CPUMillis: int(in.GetCpuMillis()), MemoryMiB: int(in.GetMemoryMib()), Env: in.GetEnv(),
		HealthPath: in.GetHealthPath(), RestartPolicy: in.GetRestartPolicy(), SLATarget: in.GetSlaTarget(),
	}
	for _, p := range in.GetPorts() {
		spec.Ports = append(spec.Ports, contracts.Port{Container: int(p.Container), Host: int(p.Host), Protocol: p.Protocol})
	}
	started, err := s.svc.StartCreate(ctx, identity.From(ctx), spec, toIdempotency(r.Idempotency))
	if err != nil {
		return nil, err
	}
	return toProto(started), nil
}

// StartDelete implements the RPC.
func (s *Server) StartDelete(ctx context.Context, r *orchestratorv1.StartDeleteRequest) (*orchestratorv1.StartSagaResponse, error) {
	id, err := uuid.Parse(r.ContainerId)
	if err != nil {
		return nil, apperr.Invalid("container_id", "must be a UUID")
	}
	started, err := s.svc.StartDelete(ctx, identity.From(ctx), id, toIdempotency(r.Idempotency))
	if err != nil {
		return nil, err
	}
	return toProto(started), nil
}

// FindReplay implements the RPC.
func (s *Server) FindReplay(ctx context.Context, r *orchestratorv1.FindReplayRequest) (*orchestratorv1.FindReplayResponse, error) {
	idem := toIdempotency(r.Idempotency)
	if idem == nil {
		return nil, apperr.Invalid("idempotency", "is required")
	}
	prior, err := s.svc.FindReplay(ctx, identity.From(ctx), *idem)
	if err != nil {
		return nil, err
	}
	if prior == nil {
		return &orchestratorv1.FindReplayResponse{}, nil
	}
	return &orchestratorv1.FindReplayResponse{Saga: toProto(*prior)}, nil
}

// GetSaga implements the RPC.
func (s *Server) GetSaga(ctx context.Context, r *orchestratorv1.GetSagaRequest) (*orchestratorv1.GetSagaResponse, error) {
	id, err := uuid.Parse(r.Id)
	if err != nil {
		return nil, apperr.Invalid("id", "must be a UUID")
	}
	g, steps, err := s.svc.Get(ctx, identity.From(ctx), id)
	if err != nil {
		return nil, err
	}
	out := &orchestratorv1.Saga{
		Id: g.ID.String(), Type: string(g.Type), Status: string(g.Status), CurrentStep: int32(g.Step), //nolint:gosec // a small counter
		ContainerId: g.ContainerID.String(), UserId: g.UserID.String(), Error: g.Error,
		CreatedAt: timestamppb.New(g.CreatedAt), UpdatedAt: timestamppb.New(g.UpdatedAt),
	}
	for _, st := range steps {
		p := &orchestratorv1.SagaStep{
			Step: int32(st.Step), Name: st.Name, Direction: string(st.Direction), Status: string(st.Status), //nolint:gosec // a small counter
			Error: st.Error, Attempt: int32(st.Attempt), StartedAt: timestamppb.New(st.StartedAt), //nolint:gosec // a small counter
		}
		if st.FinishedAt != nil {
			p.FinishedAt = timestamppb.New(*st.FinishedAt)
		}
		out.Steps = append(out.Steps, p)
	}
	return &orchestratorv1.GetSagaResponse{Saga: out}, nil
}
