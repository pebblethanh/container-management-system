package app

import (
	"sync"
	"time"

	"github.com/google/uuid"
)

// intents remembers when CMS itself was stopping or restarting a container, so
// the "die" event that Docker emits is not mistaken for a crash.
type intents struct {
	mu      sync.Mutex
	windows map[uuid.UUID][]window
}

type window struct{ from, to time.Time } // to is zero while the action runs

const (
	keepWindow = 10 * time.Minute
	clockSlack = 500 * time.Millisecond
)

func (i *intents) begin(id uuid.UUID, now time.Time) (end func(time.Time)) {
	i.mu.Lock()
	defer i.mu.Unlock()
	if i.windows == nil {
		i.windows = map[uuid.UUID][]window{}
	}
	for k, ws := range i.windows { // forget old windows so the map stays small
		if w := ws[len(ws)-1]; !w.to.IsZero() && now.Sub(w.to) > keepWindow {
			delete(i.windows, k)
		}
	}
	i.windows[id] = append(i.windows[id], window{from: now})
	n := len(i.windows[id]) - 1
	return func(at time.Time) {
		i.mu.Lock()
		defer i.mu.Unlock()
		if ws := i.windows[id]; n < len(ws) {
			ws[n].to = at
		}
	}
}

func (i *intents) covers(id uuid.UUID, at time.Time) bool {
	i.mu.Lock()
	defer i.mu.Unlock()
	for _, w := range i.windows[id] {
		if !at.Before(w.from.Add(-clockSlack)) && (w.to.IsZero() || !at.After(w.to.Add(clockSlack))) {
			return true
		}
	}
	return false
}
