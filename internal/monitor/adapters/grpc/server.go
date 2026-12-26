// Package grpc serves monitor-service's API.
package grpc

import (
	"context"
	"time"

	"github.com/google/uuid"
	"google.golang.org/grpc"
	"google.golang.org/protobuf/types/known/timestamppb"

	monitorv1 "github.com/frozenlake208/container-management-system/api/gen/cms/monitor/v1"
	"github.com/frozenlake208/container-management-system/internal/monitor/app"
	"github.com/frozenlake208/container-management-system/pkg/apperr"
	"github.com/frozenlake208/container-management-system/pkg/identity"
)

// Server adapts the use cases to gRPC.
type Server struct {
	monitorv1.UnimplementedMonitorServiceServer
	svc *app.Service
}

// Register adds the service to srv.
func Register(srv *grpc.Server, svc *app.Service) {
	monitorv1.RegisterMonitorServiceServer(srv, &Server{svc: svc})
}

func fromProto(t *timestamppb.Timestamp) time.Time {
	if t == nil {
		return time.Time{}
	}
	return t.AsTime()
}

// GetUptime implements the RPC.
func (s *Server) GetUptime(ctx context.Context, r *monitorv1.GetUptimeRequest) (*monitorv1.GetUptimeResponse, error) {
	id, err := uuid.Parse(r.ContainerId)
	if err != nil {
		return nil, apperr.Invalid("container_id", "must be a UUID")
	}
	rep, err := s.svc.Uptime(ctx, identity.From(ctx), id, fromProto(r.From), fromProto(r.To))
	if err != nil {
		return nil, err
	}
	out := &monitorv1.GetUptimeResponse{
		DowntimeMinutes: rep.Downtime.Minutes(), SlaTarget: rep.SLATarget, Status: string(rep.Status),
		ErrorBudgetMinutes: rep.ErrorBudget.Minutes(), Samples: rep.Counts.Up + rep.Counts.Down, ExcludedSamples: rep.Counts.Excluded,
		From: timestamppb.New(rep.From), To: timestamppb.New(rep.To),
	}
	if up, ok := rep.Counts.Uptime(); ok {
		out.UptimePercent = &up
	}
	return out, nil
}
