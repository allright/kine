package sqllog

import (
	"context"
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
	for _, method := range []string{"CurrentRevision", "GetCompactRevision"} {
		t.Run(method+" fails", func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				stops := countStops(t)
				db := fakedb.New(t)
				db.PutRange(1, 20)
				var rolledBack atomic.Bool
				var looks atomic.Int32
				db.FailFunc = func(asked string) error {
					if asked == method && rolledBack.Load() && looks.Add(1) == 2 {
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
					t.Errorf("the database was asked %d times, want 3", n)
				}
			})
		})
	}
}

// silentLooks is a database that does not answer one request of the
// rollback check: the request ends only with its context.
type silentLooks struct {
	*fakedb.DB
	// silent is the method that does not answer, once.
	silent atomic.Pointer[string]
}

func (d *silentLooks) hang(ctx context.Context, method string) error {
	if silent := d.silent.Load(); silent == nil || *silent != method || !d.silent.CompareAndSwap(silent, nil) {
		return nil
	}
	<-ctx.Done()
	return ctx.Err()
}

func (d *silentLooks) CurrentRevision(ctx context.Context) (int64, error) {
	if err := d.hang(ctx, "CurrentRevision"); err != nil {
		return 0, err
	}
	return d.DB.CurrentRevision(ctx)
}

func (d *silentLooks) GetCompactRevision(ctx context.Context) (int64, error) {
	if err := d.hang(ctx, "GetCompactRevision"); err != nil {
		return 0, err
	}
	return d.DB.GetCompactRevision(ctx)
}

// TestRollbackCheckGivesUpSilentDatabase: the database went back, and does
// not answer a request of the check at all. The look is given up after 5
// seconds and made again: kine stops on the two answers that follow, and
// the check does not wait for the first one for ever.
func TestRollbackCheckGivesUpSilentDatabase(t *testing.T) {
	for _, method := range []string{"CurrentRevision", "GetCompactRevision"} {
		t.Run(method+" does not answer", func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				stops := countStops(t)
				db := &silentLooks{DB: fakedb.New(t)}
				db.PutRange(1, 20)
				_, events := startPoll(t, db)

				// The database goes back at 11 s; the look at 15 s gets no answer
				// and is given up at 20 s, the two that follow are at 20 s and 21 s.
				sentWithin(t, events, 11*time.Second)
				db.Remove(16, 17, 18, 19, 20)
				db.silent.Store(&method)
				sentWithin(t, events, 9500*time.Millisecond)
				if n := stops.Load(); n != 0 {
					t.Fatalf("kine stopped %d times before the second answer, want none", n)
				}
				sentWithin(t, events, time.Second)
				if n := stops.Load(); n != 1 {
					t.Fatalf("kine stopped %d times after the looks at 20 s and 21 s, want 1", n)
				}
			})
		})
	}
}
