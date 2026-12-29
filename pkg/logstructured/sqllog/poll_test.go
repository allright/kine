package sqllog

import "testing"

// TestGapNotPassedWithoutRow: row 10 is not visible, row 11 is, and each poll
// query takes longer than a second. The event of row 11 is not sent until row 10
// or its fill row is visible.
func TestGapNotPassedWithoutRow(t *testing.T) {
	t.Skip("TODO: not written yet")
}

// TestGapPassedAfterFillInserted: Fill inserts the fill row of revision 10.
// The event of row 11 is sent and the fill row is not shown to watchers.
func TestGapPassedAfterFillInserted(t *testing.T) {
	t.Skip("TODO: not written yet")
}

// TestGapPassedAfterRowAppears: Fill answers that revision 10 is taken.
// The events of rows 10 and 11 are sent in order.
func TestGapPassedAfterRowAppears(t *testing.T) {
	t.Skip("TODO: not written yet")
}

// TestGapPassedWhenFillOnlyErrors: Fill always returns an error, as MySQL does
// for a taken revision, and row 10 has appeared. The events of rows 10 and 11 are sent.
func TestGapPassedWhenFillOnlyErrors(t *testing.T) {
	t.Skip("TODO: not written yet")
}

// TestFillErrorIsRetriedNotSkipped: Fill fails twice and inserts the fill row
// on the third call. The event of row 11 is sent after the third call, not before.
func TestFillErrorIsRetriedNotSkipped(t *testing.T) {
	t.Skip("TODO: not written yet")
}

// TestPollStandsWhileFillHangs: Fill does not answer for a minute. Each call is
// cut off after 2 seconds and repeated, the event of row 11 is not sent and
// WaitSettled(11) waits. When row 10 appears, the events of rows 10 and 11 are
// sent and neither is lost.
func TestPollStandsWhileFillHangs(t *testing.T) {
	t.Skip("TODO: not written yet")
}

// TestWaitSettledHonoursContext: the context of WaitSettled expires before
// the revision is settled. It returns the context error and leaves nothing waiting.
func TestWaitSettledHonoursContext(t *testing.T) {
	t.Skip("TODO: not written yet")
}

// TestInitialPassFillsOldGaps: at start there is a gap below the current
// revision. Fill is called for it, WaitSettled and SettledRevision do not return
// before the initial pass ends, and the events of the pass are not sent to watchers.
func TestInitialPassFillsOldGaps(t *testing.T) {
	t.Skip("TODO: not written yet")
}

// TestCompactedNumbersAreNotGaps: during the initial pass the compact
// revision grows and rows below it disappear. Fill is not called for them and
// the pass reaches its end.
func TestCompactedNumbersAreNotGaps(t *testing.T) {
	t.Skip("TODO: not written yet")
}

// TestPollStopsWhenDatabaseRevisionWentBack: the highest revision of the
// database is below the settled revision in two checks in a row. kine stops.
func TestPollStopsWhenDatabaseRevisionWentBack(t *testing.T) {
	t.Skip("TODO: not written yet")
}

// TestNoStopWhenPollAdvancesDuringCheck: the poll moves on between the read
// of its own revision and the answer of the database; one check says the database
// is behind, the next does not. kine does not stop.
func TestNoStopWhenPollAdvancesDuringCheck(t *testing.T) {
	t.Skip("TODO: not written yet")
}
