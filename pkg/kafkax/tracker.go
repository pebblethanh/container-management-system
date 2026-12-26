package kafkax

// tracker finds the offset that is safe to commit for one partition when its
// records finish out of order: everything before the oldest unfinished record.
type tracker struct {
	pending []offsetState
	index   map[int64]int // offset → position in pending, relative to base
	base    int
	next    int64 // next offset to consume; -1 until something finished
	dirty   bool
}

type offsetState struct {
	offset int64
	done   bool
}

func newTracker() *tracker { return &tracker{index: map[int64]int{}, next: -1} }

func (t *tracker) add(offset int64) {
	t.index[offset] = t.base + len(t.pending)
	t.pending = append(t.pending, offsetState{offset: offset})
}

func (t *tracker) finish(offset int64) {
	i, ok := t.index[offset]
	if !ok {
		return
	}
	t.pending[i-t.base].done = true
	n := 0
	for n < len(t.pending) && t.pending[n].done {
		t.next, t.dirty = t.pending[n].offset+1, true
		delete(t.index, t.pending[n].offset)
		n++
	}
	t.pending, t.base = t.pending[n:], t.base+n
}
