package gateway

import (
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"log/slog"
	"math"
	"net/http"
	"regexp"
	"runtime/debug"
	"strconv"
	"time"

	"github.com/go-chi/chi/v5"
	"github.com/go-chi/chi/v5/middleware"
	"github.com/google/uuid"
	"github.com/prometheus/client_golang/prometheus"
	"golang.org/x/sync/singleflight"
	"golang.org/x/time/rate"

	userv1 "github.com/frozenlake208/container-management-system/api/gen/cms/user/v1"
	"github.com/frozenlake208/container-management-system/pkg/apperr"
	"github.com/frozenlake208/container-management-system/pkg/identity"
	"github.com/frozenlake208/container-management-system/pkg/observability"
)

// requestID gives every request an ID (FR-GW-03). A client may supply its own
// UUID to correlate its logs with ours.
func requestID(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		id, err := uuid.Parse(r.Header.Get("X-Request-ID"))
		if err != nil {
			if id, err = uuid.NewV7(); err != nil {
				id = uuid.New()
			}
		}
		w.Header().Set("X-Request-ID", id.String())
		next.ServeHTTP(w, r.WithContext(observability.WithRequestID(r.Context(), id.String())))
	})
}

// observe logs and measures every request. It never logs headers or bodies.
func observe(log *slog.Logger, reg prometheus.Registerer) func(http.Handler) http.Handler {
	labels := []string{"service", "route", "method", "code"}
	total := prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "http_requests_total", Help: "HTTP requests completed.",
	}, labels)
	duration := prometheus.NewHistogramVec(prometheus.HistogramOpts{
		Name: "http_request_duration_seconds", Help: "HTTP request latency; log streams are not included.",
		Buckets: observability.LatencyBuckets,
	}, labels)
	reg.MustRegister(total, duration)
	return func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			start := time.Now()
			ww := middleware.NewWrapResponseWriter(w, r.ProtoMajor)
			defer func() {
				status := ww.Status()
				if status == 0 {
					status = http.StatusOK
				}
				route := chi.RouteContext(r.Context()).RoutePattern()
				if route == "" || route == "/*" {
					route = "none"
				}
				method := r.Method
				if status == http.StatusMethodNotAllowed || route == "none" {
					method = "other" // clients can invent methods; labels must stay bounded
				}
				l := []string{"gateway", route, method, strconv.Itoa(status)}
				total.WithLabelValues(l...).Inc()
				if ww.Header().Get("Content-Type") != eventStream {
					duration.WithLabelValues(l...).Observe(time.Since(start).Seconds())
				}
				level := slog.LevelInfo
				if route == "/healthz" || route == "/readyz" {
					level = slog.LevelDebug
				}
				log.Log(r.Context(), level, "request", "method", r.Method, "route", route, "path", r.URL.Path,
					"status", status, "duration_ms", time.Since(start).Milliseconds())
			}()
			next.ServeHTTP(ww, r)
		})
	}
}

func (s *server) recoverPanics(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		defer func() {
			p := recover()
			if p == nil {
				return
			}
			if err, ok := p.(error); ok && errors.Is(err, http.ErrAbortHandler) {
				panic(p)
			}
			s.log.ErrorContext(r.Context(), "handler panicked", "panic", fmt.Sprint(p), "stack", string(debug.Stack()))
			writeProblem(w, r, http.StatusInternalServerError, "INTERNAL", "internal error")
		}()
		next.ServeHTTP(w, r)
	})
}

var errBadKey = apperr.New(apperr.KindUnauthenticated, "INVALID_API_KEY", "the API key is missing, unknown or revoked")

var keyRE = regexp.MustCompile(`^cms_[0-9A-Za-z]{8}_[0-9A-Za-z]{32}$`)

// badKeyTTL is short so that a new key works soon after a premature attempt.
const badKeyTTL = 5 * time.Second

type principal struct {
	keyID  string
	caller identity.Caller
	err    error
}

// authenticator resolves API keys through user-service and caches the answers
// (FR-GW-02). A revoked key therefore keeps working for up to the TTL.
type authenticator struct {
	users  userv1.UserServiceClient
	ttl    time.Duration
	cache  *ttlCache[string, principal]
	flight singleflight.Group
}

func newAuthenticator(users userv1.UserServiceClient, ttl time.Duration) *authenticator {
	return &authenticator{users: users, ttl: ttl, cache: newTTLCache[string, principal](cacheSize)}
}

func (a *authenticator) resolve(ctx context.Context, key string) (principal, error) {
	if !keyRE.MatchString(key) {
		return principal{}, errBadKey
	}
	sum := sha256.Sum256([]byte(key))
	hash := string(sum[:])
	if p, ok := a.cache.get(hash); ok {
		return p, p.err
	}
	v, err, _ := a.flight.Do(hash, func() (any, error) {
		// Others wait for this answer, so one client leaving must not cancel it.
		ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
		defer cancel()
		res, err := a.users.Authenticate(ctx, &userv1.AuthenticateRequest{KeyHash: sum[:]})
		if err != nil {
			e := asAppErr(err)
			if e.Kind == apperr.KindUnauthenticated {
				a.cache.set(hash, principal{err: e}, badKeyTTL)
			}
			return principal{}, e
		}
		user, err := uuid.Parse(res.UserId)
		if err != nil {
			return principal{}, fmt.Errorf("user-service returned a bad user ID: %w", err)
		}
		p := principal{keyID: res.KeyId, caller: identity.Caller{UserID: user, Role: identity.Role(res.Role)}}
		a.cache.set(hash, p, a.ttl)
		return p, nil
	})
	if err != nil {
		return principal{}, err
	}
	return v.(principal), nil
}

type principalKey struct{}

func (s *server) authenticate(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		p, err := s.auth.resolve(r.Context(), r.Header.Get("X-API-Key"))
		if err != nil {
			s.fail(w, r, err)
			return
		}
		ctx := identity.With(r.Context(), p.caller)
		next.ServeHTTP(w, r.WithContext(context.WithValue(ctx, principalKey{}, p)))
	})
}

type limiter = rate.Limiter

// rateLimit applies a token bucket per API key (FR-GW-05).
func (s *server) rateLimit(next http.Handler) http.Handler {
	// A bucket idle for this long is full again, so forgetting it changes nothing.
	idle := time.Duration(float64(s.cfg.RateBurst)/s.cfg.RateLimit*float64(time.Second)) + time.Minute
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		p, _ := r.Context().Value(principalKey{}).(principal)
		l := s.limits.touch(p.keyID, idle, func() *limiter {
			return rate.NewLimiter(rate.Limit(s.cfg.RateLimit), s.cfg.RateBurst)
		})
		res := l.Reserve()
		if wait := res.Delay(); wait > 0 {
			res.Cancel()
			w.Header().Set("Retry-After", strconv.Itoa(int(math.Ceil(wait.Seconds()))))
			writeProblem(w, r, http.StatusTooManyRequests, "RATE_LIMITED",
				fmt.Sprintf("this API key may send %g requests per second", s.cfg.RateLimit))
			return
		}
		next.ServeHTTP(w, r)
	})
}
