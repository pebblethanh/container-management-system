// Package observability wires logging, metrics, health and tracing the same way
// in every service.
package observability

import (
	"context"
	"io"
	"log/slog"
	"strings"

	"go.opentelemetry.io/otel/trace"
)

type ctxKey int

const (
	requestIDKey ctxKey = iota
	sagaIDKey
	containerIDKey
)

// WithRequestID attaches the correlation ID that every log line carries.
func WithRequestID(ctx context.Context, id string) context.Context {
	return context.WithValue(ctx, requestIDKey, id)
}

// RequestID returns the correlation ID in ctx, or "".
func RequestID(ctx context.Context) string { return str(ctx, requestIDKey) }

// WithSagaID attaches a saga ID to every log line written with ctx.
func WithSagaID(ctx context.Context, id string) context.Context {
	return context.WithValue(ctx, sagaIDKey, id)
}

// WithContainerID attaches a container ID to every log line written with ctx.
func WithContainerID(ctx context.Context, id string) context.Context {
	return context.WithValue(ctx, containerIDKey, id)
}

func str(ctx context.Context, k ctxKey) string {
	s, _ := ctx.Value(k).(string)
	return s
}

// secretKeys are attribute names whose values must never reach a log line.
var secretKeys = map[string]bool{
	"api_key": true, "x-api-key": true, "authorization": true, "password": true,
	"secret": true, "token": true, "env": true, "body": true, "database_url": true,
}

const redacted = "[REDACTED]"

// NewLogger returns a JSON logger with the fields the log pipeline relies on:
// ts, level, service, msg and request_id on every line, plus saga_id,
// container_id and trace_id when the context knows them.
func NewLogger(w io.Writer, service, level string) *slog.Logger {
	var lvl slog.Level
	if err := lvl.UnmarshalText([]byte(level)); err != nil {
		lvl = slog.LevelInfo
	}
	h := slog.NewJSONHandler(w, &slog.HandlerOptions{
		Level: lvl,
		ReplaceAttr: func(groups []string, a slog.Attr) slog.Attr {
			if len(groups) == 0 {
				switch a.Key {
				case slog.TimeKey:
					a.Key = "ts"
					return a
				case slog.LevelKey:
					return slog.String("level", strings.ToLower(a.Value.String()))
				}
			}
			if secretKeys[strings.ToLower(a.Key)] {
				return slog.String(a.Key, redacted)
			}
			return a
		},
	})
	return slog.New(ctxHandler{h.WithAttrs([]slog.Attr{slog.String("service", service)})})
}

type ctxHandler struct{ slog.Handler }

func (h ctxHandler) Handle(ctx context.Context, r slog.Record) error {
	r.AddAttrs(slog.String("request_id", RequestID(ctx)))
	if v := str(ctx, sagaIDKey); v != "" {
		r.AddAttrs(slog.String("saga_id", v))
	}
	if v := str(ctx, containerIDKey); v != "" {
		r.AddAttrs(slog.String("container_id", v))
	}
	if sc := trace.SpanContextFromContext(ctx); sc.HasTraceID() {
		r.AddAttrs(slog.String("trace_id", sc.TraceID().String()))
	}
	return h.Handler.Handle(ctx, r)
}

func (h ctxHandler) WithAttrs(a []slog.Attr) slog.Handler { return ctxHandler{h.Handler.WithAttrs(a)} }
func (h ctxHandler) WithGroup(n string) slog.Handler      { return ctxHandler{h.Handler.WithGroup(n)} }
