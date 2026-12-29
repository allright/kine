package conformance

import "testing"

// TestHeldInsertBlocksLaterEvents: an insert is held open for 3 seconds on
// PostgreSQL. The event written after it arrives only after the commit, both in order.
func TestHeldInsertBlocksLaterEvents(t *testing.T) {
	t.Skip("TODO: not written yet")
}

// TestHeldInsertLongerThanFillDeadline: an insert is held open for 8 seconds,
// longer than several Fill deadlines. Both events arrive after the commit, each
// once, at the watchers of both kine servers.
func TestHeldInsertLongerThanFillDeadline(t *testing.T) {
	t.Skip("TODO: not written yet")
}

// TestTakenNumberGetsFiller: a revision is taken from the sequence and has no
// row. The event after it arrives at once and the late insert is refused.
func TestTakenNumberGetsFiller(t *testing.T) {
	t.Skip("TODO: not written yet")
}
