// Package grpcx builds gRPC servers and clients that share correlation IDs,
// caller identity, metrics, tracing and error mapping.
package grpcx

import (
	"context"
	"fmt"
	"log/slog"
	"net"
	"runtime/debug"
	"time"

	"github.com/google/uuid"
	"github.com/prometheus/client_golang/prometheus"
	"go.opentelemetry.io/contrib/instrumentation/google.golang.org/grpc/otelgrpc"
	"google.golang.org/grpc"
	"google.golang.org/grpc/backoff"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/health"
	healthpb "google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/keepalive"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"

	"github.com/frozenlake208/container-management-system/pkg/identity"
	"github.com/frozenlake208/container-management-system/pkg/observability"
)

const (
	mdRequestID = "x-request-id"
	mdUserID    = "x-user-id"
	mdRole      = "x-user-role"
)

// NewServer returns a server with the shared interceptors and a health service.
func NewServer(service string, log *slog.Logger, reg prometheus.Registerer) *grpc.Server {
	labels := []string{"service", "method", "code"}
	handled := prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "grpc_server_handled_total", Help: "RPCs completed, by code.",
	}, labels)
	duration := prometheus.NewHistogramVec(prometheus.HistogramOpts{
		Name: "grpc_server_handling_seconds", Help: "RPC latency.", Buckets: observability.LatencyBuckets,
	}, labels)
	reg.MustRegister(handled, duration)

	finish := func(ctx context.Context, method string, start time.Time, err error) error {
		mapped := ToStatus(err)
		code := status.Code(mapped)
		handled.WithLabelValues(service, method, code.String()).Inc()
		duration.WithLabelValues(service, method, code.String()).Observe(time.Since(start).Seconds())
		level := slog.LevelDebug
		if code == codes.Internal || code == codes.Unknown || code == codes.Unavailable {
			level = slog.LevelError
		}
		log.Log(ctx, level, "rpc handled", "method", method, "code", code.String(), "error", err)
		return mapped
	}
	srv := grpc.NewServer(
		grpc.StatsHandler(otelgrpc.NewServerHandler()),
		grpc.KeepaliveEnforcementPolicy(keepalive.EnforcementPolicy{MinTime: 10 * time.Second, PermitWithoutStream: true}),
		grpc.UnaryInterceptor(func(ctx context.Context, req any, info *grpc.UnaryServerInfo, h grpc.UnaryHandler) (resp any, err error) {
			ctx, start := incoming(ctx), time.Now()
			defer func() {
				err = recovered(ctx, log, recover(), err)
				err = finish(ctx, info.FullMethod, start, err)
			}()
			return h(ctx, req)
		}),
		grpc.StreamInterceptor(func(s any, ss grpc.ServerStream, info *grpc.StreamServerInfo, h grpc.StreamHandler) (err error) {
			ctx, start := incoming(ss.Context()), time.Now()
			defer func() {
				err = recovered(ctx, log, recover(), err)
				err = finish(ctx, info.FullMethod, start, err)
			}()
			return h(s, ctxStream{ss, ctx})
		}),
	)
	healthpb.RegisterHealthServer(srv, health.NewServer())
	return srv
}

type ctxStream struct {
	grpc.ServerStream
	ctx context.Context //nolint:containedctx // this is how gRPC passes a stream's context
}

func (s ctxStream) Context() context.Context { return s.ctx }

func recovered(ctx context.Context, log *slog.Logger, p any, err error) error {
	if p == nil {
		return err
	}
	log.ErrorContext(ctx, "handler panicked", "panic", fmt.Sprint(p), "stack", string(debug.Stack()))
	return status.Error(codes.Internal, "internal error")
}

func incoming(ctx context.Context) context.Context {
	md, _ := metadata.FromIncomingContext(ctx)
	get := func(k string) string {
		if v := md.Get(k); len(v) > 0 {
			return v[0]
		}
		return ""
	}
	ctx = observability.WithRequestID(ctx, get(mdRequestID))
	if id, err := uuid.Parse(get(mdUserID)); err == nil {
		ctx = identity.With(ctx, identity.Caller{UserID: id, Role: identity.Role(get(mdRole))})
	}
	return ctx
}

func outgoing(ctx context.Context) context.Context {
	kv := []string{mdRequestID, observability.RequestID(ctx)}
	if c := identity.From(ctx); c.Role != "" {
		kv = append(kv, mdUserID, c.UserID.String(), mdRole, string(c.Role))
	}
	return metadata.AppendToOutgoingContext(ctx, kv...)
}

// Serve listens on addr until ctx is cancelled, then drains.
func Serve(ctx context.Context, srv *grpc.Server, addr string) error {
	lis, err := (&net.ListenConfig{}).Listen(ctx, "tcp", addr)
	if err != nil {
		return fmt.Errorf("listen on %s: %w", addr, err)
	}
	return ServeListener(ctx, srv, lis)
}

// ServeListener is Serve on an existing listener.
func ServeListener(ctx context.Context, srv *grpc.Server, lis net.Listener) error {
	errc := make(chan error, 1)
	go func() { errc <- srv.Serve(lis) }()
	select {
	case err := <-errc:
		return fmt.Errorf("serve gRPC: %w", err)
	case <-ctx.Done():
	}
	force := time.AfterFunc(5*time.Second, srv.Stop) // log streams never end by themselves
	defer force.Stop()
	srv.GracefulStop()
	return nil
}

// Dial returns a connection that reconnects by itself. Services talk over a
// private network, so there is no transport security.
func Dial(addr string) (*grpc.ClientConn, error) {
	// passthrough looks the name up at every dial. gRPC's own DNS resolver does
	// so at most every 30 s, and a restarted container can have a new address.
	conn, err := grpc.NewClient("passthrough:///"+addr,
		grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithStatsHandler(otelgrpc.NewClientHandler()),
		grpc.WithConnectParams(grpc.ConnectParams{
			Backoff:           backoff.Config{BaseDelay: 200 * time.Millisecond, Multiplier: 1.6, Jitter: 0.2, MaxDelay: 3 * time.Second},
			MinConnectTimeout: 3 * time.Second,
		}),
		grpc.WithKeepaliveParams(keepalive.ClientParameters{Time: 20 * time.Second, Timeout: 5 * time.Second}),
		grpc.WithUnaryInterceptor(func(ctx context.Context, method string, req, reply any, cc *grpc.ClientConn, inv grpc.UnaryInvoker, opts ...grpc.CallOption) error {
			return inv(outgoing(ctx), method, req, reply, cc, opts...)
		}),
		grpc.WithStreamInterceptor(func(ctx context.Context, desc *grpc.StreamDesc, cc *grpc.ClientConn, method string, st grpc.Streamer, opts ...grpc.CallOption) (grpc.ClientStream, error) {
			return st(outgoing(ctx), desc, cc, method, opts...)
		}),
	)
	if err != nil {
		return nil, fmt.Errorf("dial %s: %w", addr, err)
	}
	return conn, nil
}

// HealthCheck returns a readiness check for the service behind conn.
func HealthCheck(conn *grpc.ClientConn) observability.Check {
	return func(ctx context.Context) error {
		res, err := healthpb.NewHealthClient(conn).Check(ctx, &healthpb.HealthCheckRequest{})
		if err != nil {
			return fmt.Errorf("health check: %w", err)
		}
		if res.Status != healthpb.HealthCheckResponse_SERVING {
			return fmt.Errorf("health check: %s", res.Status)
		}
		return nil
	}
}
