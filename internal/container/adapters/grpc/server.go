// Package grpc serves container-service's synchronous API (FR-CS-07).
package grpc

import (
	"context"
	"maps"
	"slices"
	"time"

	"github.com/google/uuid"
	"google.golang.org/grpc"
	"google.golang.org/protobuf/types/known/timestamppb"

	containerv1 "github.com/frozenlake208/container-management-system/api/gen/cms/container/v1"
	"github.com/frozenlake208/container-management-system/internal/container/app"
	"github.com/frozenlake208/container-management-system/internal/container/domain"
	"github.com/frozenlake208/container-management-system/pkg/apperr"
	"github.com/frozenlake208/container-management-system/pkg/identity"
)

// Server adapts the use cases to gRPC.
type Server struct {
	containerv1.UnimplementedContainerServiceServer
	svc *app.Service
}

// Register adds the service to srv.
func Register(srv *grpc.Server, svc *app.Service) {
	containerv1.RegisterContainerServiceServer(srv, &Server{svc: svc})
}

func parseID(s string) (uuid.UUID, error) {
	id, err := uuid.Parse(s)
	if err != nil {
		return id, apperr.Invalid("id", "must be a UUID")
	}
	return id, nil
}

func seconds(n int32) time.Duration { return time.Duration(n) * time.Second }

func toProto(c domain.Container) *containerv1.Container {
	out := &containerv1.Container{
		Id: c.ID.String(), OwnerId: c.OwnerID.String(), Name: c.Spec.Name, Image: c.Spec.Image, State: string(c.State),
		CpuMillis: int32(c.Spec.CPUMillis), MemoryMib: int32(c.Spec.MemoryMiB), //nolint:gosec // bounded by ContainerSpec.Normalize
		EnvKeys: slices.Sorted(maps.Keys(c.Spec.Env)), HealthPath: c.Spec.HealthPath, RestartPolicy: c.Spec.RestartPolicy,
		SlaTarget: c.Spec.SLATarget, DockerId: c.DockerID, Host: c.Host(), Health: c.Health,
		HealthPort: int32(c.HealthPort()), //nolint:gosec // a port
		CreatedAt:  timestamppb.New(c.CreatedAt), UpdatedAt: timestamppb.New(c.UpdatedAt),
	}
	for _, p := range c.Spec.Ports {
		out.Ports = append(out.Ports, &containerv1.Port{Container: int32(p.Container), Host: int32(p.Host), Protocol: p.Protocol}) //nolint:gosec // ports
	}
	return out
}

func statsToProto(s app.Stats) *containerv1.Stats {
	return &containerv1.Stats{
		ContainerId: s.ContainerID.String(), OwnerId: s.OwnerID.String(), CpuPercent: s.CPUPercent,
		MemoryBytes: s.MemoryBytes, MemoryLimitBytes: s.MemoryLimit, NetworkRxBytes: s.NetworkRx, NetworkTxBytes: s.NetworkTx,
		SampledAt: timestamppb.New(s.At),
	}
}

// GetContainer implements the RPC.
func (s *Server) GetContainer(ctx context.Context, r *containerv1.GetContainerRequest) (*containerv1.GetContainerResponse, error) {
	id, err := parseID(r.Id)
	if err != nil {
		return nil, err
	}
	c, err := s.svc.Get(ctx, identity.From(ctx), id)
	if err != nil {
		return nil, err
	}
	out := &containerv1.GetContainerResponse{Container: toProto(c)}
	if st, ok := s.svc.LatestStats(id); ok && c.State == domain.Running {
		out.Stats = statsToProto(st)
	}
	return out, nil
}

// ListContainers implements the RPC.
func (s *Server) ListContainers(ctx context.Context, r *containerv1.ListContainersRequest) (*containerv1.ListContainersResponse, error) {
	cs, next, err := s.svc.List(ctx, identity.From(ctx), app.ListRequest{
		Owner: r.Owner, State: r.State, PageSize: int(r.PageSize), PageToken: r.PageToken,
	})
	if err != nil {
		return nil, err
	}
	out := &containerv1.ListContainersResponse{NextPageToken: next}
	for _, c := range cs {
		out.Containers = append(out.Containers, toProto(c))
	}
	return out, nil
}

func action(id string, do func(uuid.UUID) (domain.Container, error)) (*containerv1.ActionResponse, error) {
	uid, err := parseID(id)
	if err != nil {
		return nil, err
	}
	c, err := do(uid)
	if err != nil {
		return nil, err
	}
	return &containerv1.ActionResponse{Container: toProto(c)}, nil
}

// StartContainer implements the RPC.
func (s *Server) StartContainer(ctx context.Context, r *containerv1.StartContainerRequest) (*containerv1.ActionResponse, error) {
	return action(r.Id, func(id uuid.UUID) (domain.Container, error) { return s.svc.Start(ctx, identity.From(ctx), id) })
}

// StopContainer implements the RPC.
func (s *Server) StopContainer(ctx context.Context, r *containerv1.StopContainerRequest) (*containerv1.ActionResponse, error) {
	return action(r.Id, func(id uuid.UUID) (domain.Container, error) {
		return s.svc.Stop(ctx, identity.From(ctx), id, seconds(r.TimeoutSeconds))
	})
}

// RestartContainer implements the RPC.
func (s *Server) RestartContainer(ctx context.Context, r *containerv1.RestartContainerRequest) (*containerv1.ActionResponse, error) {
	return action(r.Id, func(id uuid.UUID) (domain.Container, error) {
		return s.svc.Restart(ctx, identity.From(ctx), id, seconds(r.TimeoutSeconds))
	})
}

// GetStats implements the RPC.
func (s *Server) GetStats(ctx context.Context, r *containerv1.GetStatsRequest) (*containerv1.GetStatsResponse, error) {
	id, err := parseID(r.Id)
	if err != nil {
		return nil, err
	}
	st, err := s.svc.Stats(ctx, identity.From(ctx), id)
	if err != nil {
		return nil, err
	}
	return &containerv1.GetStatsResponse{Stats: statsToProto(st)}, nil
}

// BatchStats implements the RPC. Only other CMS services may call it.
func (s *Server) BatchStats(ctx context.Context, _ *containerv1.BatchStatsRequest) (*containerv1.BatchStatsResponse, error) {
	if identity.From(ctx).Role != identity.System {
		return nil, app.ErrForbidden
	}
	out := &containerv1.BatchStatsResponse{}
	for _, st := range s.svc.AllStats() {
		out.Stats = append(out.Stats, statsToProto(st))
	}
	return out, nil
}

// StreamLogs implements the RPC.
func (s *Server) StreamLogs(r *containerv1.StreamLogsRequest, stream grpc.ServerStreamingServer[containerv1.StreamLogsResponse]) error {
	id, err := parseID(r.Id)
	if err != nil {
		return err
	}
	ctx := stream.Context()
	return s.svc.Logs(ctx, identity.From(ctx), id, int(r.Tail), r.Follow, func(name, line string) error {
		return stream.Send(&containerv1.StreamLogsResponse{Stream: name, Line: line})
	})
}

// CheckName implements the RPC.
func (s *Server) CheckName(ctx context.Context, r *containerv1.CheckNameRequest) (*containerv1.CheckNameResponse, error) {
	return &containerv1.CheckNameResponse{}, s.svc.CheckName(ctx, identity.From(ctx), r.Name)
}
