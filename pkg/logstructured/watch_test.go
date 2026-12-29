package logstructured

import "testing"

// TestWatchStartSeesLateCommit: a watch is opened while a row with a lower
// revision is not committed yet. Its event arrives.
// Every event from the start revision arrives exactly once, in order.
func TestWatchStartSeesLateCommit(t *testing.T) {
	t.Skip("TODO: not written yet")
}

// TestWatchOpenedWhilePollStandsOnGap: the poll stands on the gap 10, rows
// 11-60 are visible, a watch is opened from revision 30. After row 10 appears the
// events 30-60 arrive, each once.
func TestWatchOpenedWhilePollStandsOnGap(t *testing.T) {
	t.Skip("TODO: not written yet")
}

// TestWatchOpenedDuringInitialPass: a watch is opened during the initial pass
// from a revision inside the tail. It opens only when the pass has ended.
// Every event from the start revision arrives exactly once, in order.
func TestWatchOpenedDuringInitialPass(t *testing.T) {
	t.Skip("TODO: not written yet")
}

// TestWatchFromZeroStartsAtSettledRevision: a watch without a start revision.
// Its first event is the one after the settled revision.
func TestWatchFromZeroStartsAtSettledRevision(t *testing.T) {
	t.Skip("TODO: not written yet")
}
