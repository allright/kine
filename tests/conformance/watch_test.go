package conformance

import "testing"

// A key is read, then deleted, and only then a watch of that single key is
// opened from the revision of the read header: the watch delivers the delete
// event, with a revision greater than the one it started from.
func TestWatchKeyFromRevisionSeesDelete(t *testing.T) {
	t.Skip("TODO")
}

// A key is written several times and the history is compacted past its first
// write: a watch opened from the revision of the first write is cancelled
// with the compaction error and a compact revision.
func TestWatchCompactedRevisionFails(t *testing.T) {
	t.Skip("TODO")
}
