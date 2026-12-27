package gateway

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strconv"
	"strings"
	"time"

	containerv1 "github.com/frozenlake208/container-management-system/api/gen/cms/container/v1"
	"github.com/frozenlake208/container-management-system/pkg/apperr"
)

const eventStream = "text/event-stream"

type logLine struct {
	Stream string `json:"stream"`
	Line   string `json:"line"`
}

func (s *server) getLogs(w http.ResponseWriter, r *http.Request) {
	tail, err := queryInt(r, "tail", defaultTail, 0, 10000)
	if err != nil {
		s.fail(w, r, err)
		return
	}
	follow := false
	if v := r.URL.Query().Get("follow"); v != "" {
		if follow, err = strconv.ParseBool(v); err != nil {
			s.fail(w, r, apperr.Invalid("follow", "must be true or false"))
			return
		}
	}
	if follow {
		s.followLogs(w, r, int32(tail)) //nolint:gosec // at most 10000
		return
	}
	s.withID(w, r, rpcTimeout, func(ctx context.Context, id string) (any, error) {
		stream, err := s.containers.StreamLogs(ctx, &containerv1.StreamLogsRequest{Id: id, Tail: int32(tail)}) //nolint:gosec // at most 10000
		if err != nil {
			return nil, err
		}
		out := struct {
			Lines []logLine `json:"lines"`
		}{[]logLine{}}
		for {
			m, err := stream.Recv()
			if errors.Is(err, io.EOF) {
				return out, nil
			}
			if err != nil {
				return nil, err
			}
			out.Lines = append(out.Lines, logLine{m.Stream, m.Line})
		}
	})
}

// followLogs streams log lines as server-sent events until the container's log
// ends or the client leaves.
func (s *server) followLogs(w http.ResponseWriter, r *http.Request, tail int32) {
	id, err := pathID(r, "id")
	if err != nil {
		s.fail(w, r, err)
		return
	}
	ctx, cancel := context.WithCancel(r.Context())
	defer cancel()
	// A quiet container sends nothing for a long time, so find out now whether
	// this request may proceed, while a plain error response is still possible.
	if _, err := s.containers.GetContainer(ctx, &containerv1.GetContainerRequest{Id: id}); err != nil {
		s.fail(w, r, err)
		return
	}
	stream, err := s.containers.StreamLogs(ctx, &containerv1.StreamLogsRequest{Id: id, Tail: tail, Follow: true})
	if err != nil {
		s.fail(w, r, err)
		return
	}
	lines, end := make(chan *containerv1.StreamLogsResponse), make(chan error, 1)
	go func() {
		for {
			m, err := stream.Recv()
			if err != nil {
				end <- err
				return
			}
			select {
			case lines <- m:
			case <-ctx.Done():
				return
			}
		}
	}()

	h := w.Header()
	h.Set("Content-Type", eventStream)
	h.Set("Cache-Control", "no-store")
	h.Set("X-Accel-Buffering", "no")
	w.WriteHeader(http.StatusOK)
	rc := http.NewResponseController(w)
	send := func(event, data string) error {
		// A client that stops reading must not hold the stream open for ever.
		_ = rc.SetWriteDeadline(time.Now().Add(10 * time.Second))
		var err error
		if event == "" {
			_, err = io.WriteString(w, ": keep-alive\n\n")
		} else {
			_, err = fmt.Fprintf(w, "event: %s\ndata: %s\n\n", event, newlines.Replace(data))
		}
		return errors.Join(err, rc.Flush())
	}
	beat := time.NewTicker(s.cfg.Heartbeat)
	defer beat.Stop()
	err = send("", "")
	for err == nil {
		select {
		case <-ctx.Done():
			return
		case m := <-lines:
			err = send(m.Stream, m.Line)
		case <-beat.C:
			err = send("", "")
		case e := <-end:
			if errors.Is(e, io.EOF) {
				_ = send("end", "")
				return
			}
			b, _ := json.Marshal(problemOf(r, asAppErr(e)))
			_ = send("error", string(b))
			return
		}
	}
}

// newlines keeps a log line that contains line breaks inside one event.
var newlines = strings.NewReplacer("\r\n", "\ndata: ", "\n", "\ndata: ", "\r", "\ndata: ")
