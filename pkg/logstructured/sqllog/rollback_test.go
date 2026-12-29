package sqllog

import (
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/k3s-io/kine/pkg/logstructured/fakedb"
)

// TestRollbackCheckAsksAgainAfterFailedSecondLook: the database is found
// behind the settled revision, and its answer to the second look, a poll
// interval later, is an error. An error says nothing about the revisions:
// the look is made again a poll interval later, and kine stops on that
// answer, not 5 seconds later when the database may have caught up.
func TestRollbackCheckAsksAgainAfterFailedSecondLook(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		stops := countStops(t)
		db := fakedb.New(t)
		db.PutRange(1, 20)
		var rolledBack atomic.Bool
		var looks atomic.Int32
		db.FailFunc = func(method string) error {
			if method == "CurrentRevision" && rolledBack.Load() && looks.Add(1) == 2 {
				return fakedb.ErrBroken
			}
			return nil
		}
		_, events := startPoll(t, db)

		// The checks are made every 5 seconds from the start: the database goes
		// back at 11 s, the first look is at 15 s, the failed one at 16 s.
		sentWithin(t, events, 11*time.Second)
		db.Remove(16, 17, 18, 19, 20)
		rolledBack.Store(true)
		sentWithin(t, events, 5500*time.Millisecond)
		if n := stops.Load(); n != 0 {
			t.Fatalf("kine stopped %d times after a look that failed, want none", n)
		}
		sentWithin(t, events, time.Second)
		if n := stops.Load(); n != 1 {
			t.Fatalf("kine stopped %d times after the look repeated at 17 s, want 1", n)
		}
		if n := looks.Load(); n != 3 {
			t.Errorf("the database was asked for its revision %d times, want 3", n)
		}
	})
}
