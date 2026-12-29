package sqllog

import (
	"context"
	"errors"
	"slices"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/k3s-io/kine/pkg/drivers"
	"github.com/k3s-io/kine/pkg/logstructured/internal/fakedb"
	"github.com/k3s-io/kine/pkg/server"
)

var errFill = errors.New("fill failed")

// startPoll starts the poll loop of a log over db and returns the channel it
// sends its batches to. The loop is stopped and awaited when the test ends.
func startPoll(t *testing.T, db *fakedb.DB) (*SQLLog, chan server.EventBatch) {
	t.Helper()
	ctx, cancel := context.WithCancel(t.Context())
	wg := &sync.WaitGroup{}
	s := New(db, wg, &drivers.Config{PollInterval: time.Second, PollBatchSize: 500})
	s.ctx = ctx
	events, err := s.startWatch()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		cancel()
		for range events {
		}
		wg.Wait()
	})
	return s, events
}

// sentWithin lets the given time pass and returns the revisions of the events
// the poll loop has sent by then. A fill row among them fails the test.
func sentWithin(t *testing.T, events chan server.EventBatch, d time.Duration) []int64 {
	t.Helper()
	time.Sleep(d)
	var revisions []int64
	for {
		synctest.Wait()
		select {
		case batch := <-events:
			for _, event := range batch.Events {
				if strings.HasPrefix(event.KV.Key, "gap-") {
					t.Errorf("fill row %s was sent to watchers", event.KV.Key)
				}
				revisions = append(revisions, event.KV.ModRevision)
			}
		default:
			return revisions
		}
	}
}

func wantSent(t *testing.T, got []int64, want ...int64) {
	t.Helper()
	if !slices.Equal(got, want) {
		t.Fatalf("events sent: %v, want %v", got, want)
	}
}

// TestGapNotPassedWithoutRow: row 10 is not visible, row 11 is, and each poll
// query takes longer than a second. The event of row 11 is not sent until row 10
// or its fill row is visible.
func TestGapNotPassedWithoutRow(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		db := fakedb.New(t)
		db.PutRange(1, 9)
		db.QueryDelay = 1500 * time.Millisecond
		db.FillFunc = func(context.Context, int64) error { return errFill }
		_, events := startPoll(t, db)

		db.Put(11)
		wantSent(t, sentWithin(t, events, 10*time.Second))

		db.Put(10)
		wantSent(t, sentWithin(t, events, 10*time.Second), 10, 11)
	})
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
