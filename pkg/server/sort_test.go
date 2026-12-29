package server

import "testing"

// Keys created after the given revision are dropped, a key created at the
// revision itself stays.
func TestPruneByRevision(t *testing.T) {
	t.Skip("TODO: drop keys above the greatest create revision")
}

// Keys are ordered by create revision, ascending or descending; keys with the
// same create revision are ordered by name.
func TestSortKVs(t *testing.T) {
	t.Skip("TODO: order keys by create revision")
}

// Sorting by key, version, mod revision or value, and filtering by mod
// revision or by the least create revision, are refused as before.
func TestRangeUnsupportedSortStillRejected(t *testing.T) {
	t.Skip("TODO: other sort targets and filters stay unsupported")
}

// A sorted range over more than 10000 keys is refused with
// ResourceExhausted instead of being read into memory.
func TestListSortedRefusesHugeRange(t *testing.T) {
	t.Skip("TODO: bound the size of a sorted range")
}
