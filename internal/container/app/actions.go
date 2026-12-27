package app

import (
	"context"
	"encoding/base64"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/google/uuid"

	"github.com/frozenlake208/container-management-system/internal/container/domain"
	"github.com/frozenlake208/container-management-system/pkg/apperr"
	"github.com/frozenlake208/container-management-system/pkg/identity"
	"github.com/frozenlake208/container-management-system/pkg/observability"
)

const (
	defaultPage    = 50
	maxPage        = 200
	maxStopTimeout = 120 * time.Second
	maxTail        = 10000
)

// ErrForbidden means the caller's role does not allow the request.
var ErrForbidden = apperr.New(apperr.KindForbidden, "FORBIDDEN", "this needs the operator role")

// Get returns a container the caller may see. Someone else's container looks
// the same as one that does not exist.
func (s *Service) Get(ctx context.Context, caller identity.Caller, id uuid.UUID) (domain.Container, error) {
	c, err := s.store.Get(ctx, id)
	if err != nil {
		return c, err
	}
	if !caller.CanAccess(c.OwnerID) {
		return domain.Container{}, domain.ErrNotFound
	}
	return c, nil
}

// ListRequest selects containers. Owner is "", "all" or a user ID.
type ListRequest struct {
	Owner     string
	State     string
	PageSize  int
	PageToken string
}

// List returns one page, newest first, and the token of the next.
func (s *Service) List(ctx context.Context, caller identity.Caller, r ListRequest) ([]domain.Container, string, error) {
	f := Filter{Owner: &caller.UserID, State: domain.State(strings.ToUpper(r.State)), Limit: r.PageSize}
	if f.State != "" && !f.State.Valid() {
		return nil, "", apperr.Invalid("state", "must be one of %v", domain.States)
	}
	switch {
	case r.Owner == "all":
		f.Owner = nil
	case r.Owner != "":
		id, err := uuid.Parse(r.Owner)
		if err != nil {
			return nil, "", apperr.Invalid("owner", "must be \"all\" or a user ID")
		}
		f.Owner = &id
	}
	if caller.Role == identity.Developer && (f.Owner == nil || *f.Owner != caller.UserID) {
		return nil, "", ErrForbidden
	}
	if f.Limit <= 0 {
		f.Limit = defaultPage
	}
	f.Limit = min(f.Limit, maxPage)
	if r.PageToken != "" {
		cur, err := decodeCursor(r.PageToken)
		if err != nil {
			return nil, "", apperr.Invalid("page_token", "is not a token from a previous page")
		}
		f.Before = &cur
	}
	limit := f.Limit
	f.Limit++ // one extra row tells whether there is a next page
	cs, err := s.store.List(ctx, f)
	if err != nil || len(cs) <= limit {
		return cs, "", err
	}
	last := cs[limit-1]
	return cs[:limit], encodeCursor(Cursor{last.CreatedAt, last.ID}), nil
}

func encodeCursor(c Cursor) string {
	return base64.RawURLEncoding.EncodeToString([]byte(c.CreatedAt.UTC().Format(time.RFC3339Nano) + "|" + c.ID.String()))
}

func decodeCursor(tok string) (Cursor, error) {
	raw, err := base64.RawURLEncoding.DecodeString(tok)
	if err != nil {
		return Cursor{}, fmt.Errorf("decode page token: %w", err)
	}
	at, id, _ := strings.Cut(string(raw), "|")
	t, terr := time.Parse(time.RFC3339Nano, at)
	u, uerr := uuid.Parse(id)
	return Cursor{t, u}, errors.Join(terr, uerr)
}

// CheckName fails when the caller already has a live container called name.
func (s *Service) CheckName(ctx context.Context, caller identity.Caller, name string) error {
	taken, err := s.store.NameTaken(ctx, caller.UserID, name)
	if err != nil {
		return err
	}
	if taken {
		return domain.ErrNameTaken
	}
	return nil
}

// Start starts a container. A running one is left alone, except that a
// container which crashed for good is started again.
func (s *Service) Start(ctx context.Context, caller identity.Caller, id uuid.UUID) (domain.Container, error) {
	return s.operate(ctx, caller, id, domain.Running, func(c domain.Container) error {
		return s.docker.Start(ctx, c.Host())
	})
}

// Stop stops a container, killing it after timeout.
func (s *Service) Stop(ctx context.Context, caller identity.Caller, id uuid.UUID, timeout time.Duration) (domain.Container, error) {
	if err := checkTimeout(timeout); err != nil {
		return domain.Container{}, err
	}
	return s.operate(ctx, caller, id, domain.Stopped, func(c domain.Container) error {
		return s.docker.Stop(ctx, c.Host(), timeout)
	})
}

// Restart stops and starts a container.
func (s *Service) Restart(ctx context.Context, caller identity.Caller, id uuid.UUID, timeout time.Duration) (domain.Container, error) {
	if err := checkTimeout(timeout); err != nil {
		return domain.Container{}, err
	}
	return s.operate(ctx, caller, id, domain.Running, func(c domain.Container) error {
		return s.docker.Restart(ctx, c.Host(), timeout)
	})
}

func checkTimeout(d time.Duration) error {
	if d < 0 || d > maxStopTimeout {
		return apperr.Invalid("timeout", "must be 0-%d seconds", int(maxStopTimeout.Seconds()))
	}
	return nil
}

// operate runs a Docker action while holding the container's row lock, so
// concurrent actions on one container run one after the other. The events that
// the action causes are published from the Docker events stream.
func (s *Service) operate(ctx context.Context, caller identity.Caller, id uuid.UUID, to domain.State, action func(domain.Container) error) (domain.Container, error) {
	ctx = observability.WithContainerID(ctx, id.String())
	var c domain.Container
	err := s.store.InTx(ctx, func(tx Tx) error {
		var err error
		if c, err = tx.Lock(ctx, id); err != nil {
			return err
		}
		if !caller.CanAccess(c.OwnerID) {
			return domain.ErrNotFound
		}
		if err := c.Operable(); err != nil {
			return err
		}
		done := s.intents.begin(id, s.now())
		defer func() { done(s.now()) }()
		if err := action(c); errors.Is(err, ErrNoContainer) {
			return domain.ErrGone
		} else if err != nil {
			return err
		}
		if err := s.refresh(ctx, &c); err != nil {
			return err
		}
		if c.State != to {
			if err := c.To(to); err != nil {
				return err
			}
		}
		return tx.Update(ctx, c)
	})
	if err != nil {
		return domain.Container{}, err
	}
	s.log.InfoContext(ctx, "container action done", "state", string(to))
	return c, nil
}

// refresh copies what only Docker knows: the host ports it picked, which change
// on every start, and the health status.
func (s *Service) refresh(ctx context.Context, c *domain.Container) error {
	r, err := s.docker.Inspect(ctx, c.Host())
	if err != nil {
		return err
	}
	if r.Running {
		c.Spec.Ports = r.Ports
	}
	c.Health = r.Health
	return nil
}

// Logs sends the last tail lines and, with follow, new lines until ctx ends.
func (s *Service) Logs(ctx context.Context, caller identity.Caller, id uuid.UUID, tail int, follow bool, emit func(stream, line string) error) error {
	if tail < 0 || tail > maxTail {
		return apperr.Invalid("tail", "must be 0-%d", maxTail)
	}
	c, err := s.Get(ctx, caller, id)
	if err != nil {
		return err
	}
	err = s.docker.Logs(ctx, c.Host(), tail, follow, emit)
	if errors.Is(err, ErrNoContainer) {
		return domain.ErrGone
	}
	return err
}
