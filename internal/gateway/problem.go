package gateway

import (
	"encoding/json"
	"errors"
	"net/http"
	"strings"
	"time"

	"github.com/frozenlake208/container-management-system/pkg/apperr"
	"github.com/frozenlake208/container-management-system/pkg/grpcx"
	"github.com/frozenlake208/container-management-system/pkg/observability"
)

const maxBody = 1 << 20

// problem is an RFC 9457 error body.
type problem struct {
	Type      string `json:"type"`
	Title     string `json:"title"`
	Status    int    `json:"status"`
	Detail    string `json:"detail"`
	RequestID string `json:"request_id"`
}

var kindStatus = map[apperr.Kind]int{
	apperr.KindInternal:        http.StatusInternalServerError,
	apperr.KindInvalid:         http.StatusBadRequest,
	apperr.KindNotFound:        http.StatusNotFound,
	apperr.KindConflict:        http.StatusConflict,
	apperr.KindUnauthenticated: http.StatusUnauthorized,
	apperr.KindForbidden:       http.StatusForbidden,
	apperr.KindUnprocessable:   http.StatusUnprocessableEntity,
	apperr.KindUnavailable:     http.StatusServiceUnavailable,
}

func newProblem(r *http.Request, status int, reason, detail string) problem {
	return problem{
		Type:  "urn:cms:problem:" + strings.ToLower(strings.ReplaceAll(reason, "_", "-")),
		Title: http.StatusText(status), Status: status, Detail: detail,
		RequestID: observability.RequestID(r.Context()),
	}
}

func problemOf(r *http.Request, e *apperr.Error) problem {
	detail := e.Detail
	if e.Field != "" {
		detail = e.Field + ": " + detail
	}
	return newProblem(r, kindStatus[e.Kind], e.Reason, detail)
}

func writeProblem(w http.ResponseWriter, r *http.Request, status int, reason, detail string) {
	write(w, "application/problem+json", status, newProblem(r, status, reason, detail))
}

// fail answers with the problem that describes err, which is either an
// *apperr.Error or a gRPC status from a backend.
func (s *server) fail(w http.ResponseWriter, r *http.Request, err error) {
	e := asAppErr(err)
	switch e.Kind {
	case apperr.KindUnauthenticated:
		w.Header().Set("WWW-Authenticate", `ApiKey header="X-API-Key"`)
	case apperr.KindUnavailable:
		w.Header().Set("Retry-After", "1")
	}
	if (e.Kind == apperr.KindInternal || e.Kind == apperr.KindUnavailable) && r.Context().Err() == nil {
		s.log.ErrorContext(r.Context(), "request failed", "error", err)
	}
	p := problemOf(r, e)
	write(w, "application/problem+json", p.Status, p)
}

func asAppErr(err error) *apperr.Error {
	var e *apperr.Error
	if errors.As(err, &e) {
		return e
	}
	return grpcx.FromStatus(err)
}

func write(w http.ResponseWriter, contentType string, status int, body any) {
	h := w.Header()
	h.Set("Content-Type", contentType)
	h.Set("Cache-Control", "no-store")
	h.Set("X-Content-Type-Options", "nosniff")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(body) // the client is gone; nobody is left to tell
}

func writeJSON(w http.ResponseWriter, status int, body any) {
	write(w, "application/json", status, body)
}

// readJSON decodes the request body into v. On failure it answers the request
// and returns false.
func (s *server) readJSON(w http.ResponseWriter, r *http.Request, v any) bool {
	rc := http.NewResponseController(w)
	_ = rc.SetReadDeadline(time.Now().Add(10 * time.Second)) // slow senders do not hold a connection
	dec := json.NewDecoder(http.MaxBytesReader(w, r.Body, maxBody))
	dec.DisallowUnknownFields()
	err := dec.Decode(v)
	if err == nil && dec.More() {
		err = errors.New("unexpected data after the JSON object")
	}
	_ = rc.SetReadDeadline(time.Time{})
	if err == nil {
		return true
	}
	var tooLarge *http.MaxBytesError
	if errors.As(err, &tooLarge) {
		writeProblem(w, r, http.StatusRequestEntityTooLarge, "BODY_TOO_LARGE", "the body may be at most 1 MiB")
		return false
	}
	s.fail(w, r, apperr.Invalid("body", "%s", strings.TrimPrefix(err.Error(), "json: ")))
	return false
}
