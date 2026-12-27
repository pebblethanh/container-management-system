// Package httpprobe checks a container's health path over HTTP.
package httpprobe

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/http"
	"syscall"
	"time"
)

// Prober implements app.Prober.
type Prober struct{ client *http.Client }

// New returns a Prober. Every probe opens a new connection, because accepting
// one is part of being healthy.
func New() *Prober {
	return &Prober{&http.Client{
		Transport:     &http.Transport{DisableKeepAlives: true, MaxResponseHeaderBytes: 64 << 10},
		CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
	}}
}

// Probe implements app.Prober. Any 2xx or 3xx answer is healthy.
func (p *Prober) Probe(ctx context.Context, url string) (time.Duration, string) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
	if err != nil {
		return 0, "bad probe URL"
	}
	req.Header.Set("User-Agent", "cms-monitor")
	start := time.Now()
	res, err := p.client.Do(req)
	if err != nil {
		return 0, reason(err)
	}
	took := time.Since(start)
	_ = res.Body.Close()
	if res.StatusCode < 200 || res.StatusCode > 399 {
		return took, fmt.Sprintf("status %d", res.StatusCode)
	}
	return took, ""
}

// reason is short and has few variants, so results can be grouped by it.
func reason(err error) string {
	var dns *net.DNSError
	var ne net.Error
	switch {
	case errors.Is(err, syscall.ECONNREFUSED):
		return "connection refused"
	case errors.As(err, &dns):
		return "host not found"
	case errors.As(err, &ne) && ne.Timeout():
		return "timeout"
	default:
		return "request failed"
	}
}
