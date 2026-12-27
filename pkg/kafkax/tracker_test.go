package kafkax

import (
	"testing"

	"github.com/stretchr/testify/require"
)

func TestTracker_CommitsOnlyBehindOldestUnfinished(t *testing.T) {
	tr := newTracker()
	for _, o := range []int64{10, 11, 14, 15} { // offsets may have gaps
		tr.add(o)
	}
	steps := []struct{ finish, commit int64 }{{11, -1}, {14, -1}, {10, 15}, {15, 16}}
	for _, s := range steps {
		tr.finish(s.finish)
		require.Equal(t, s.commit, tr.next, "after finishing %d", s.finish)
	}
	tr.add(16)
	tr.finish(99) // unknown offsets are ignored
	require.Equal(t, int64(16), tr.next)
	tr.finish(16)
	require.Equal(t, int64(17), tr.next)
	require.Empty(t, tr.pending)
	require.Empty(t, tr.index)
}
