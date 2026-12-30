package lease

import (
	"context"
	"fmt"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/google/go-cmp/cmp"
	"github.com/k3s-io/kine/pkg/server"
)

// unwatched is a storage whose watch never brings an event: the lessor
// knows only what it reads and writes itself.
type unwatched struct {
	server.Backend
}

func (unwatched) Watch(context.Context, int64) server.WatchResult {
	return server.WatchResult{Eventc: make(chan server.EventBatch), Errorc: make(chan error)}
}

// sleepUntil sleeps until the virtual time is the given time after start,
// and until the lessor has done all it can do by then.
func sleepUntil(t *testing.T, start time.Time, after time.Duration) {
	t.Helper()
	time.Sleep(time.Until(start.Add(after)))
	synctest.Wait()
}

// grant returns a new lease of the lessor.
func grant(ctx context.Context, t *testing.T, lessor *Lessor, ttl int64) int64 {
	t.Helper()
	id, err := lessor.Grant(ctx, ttl)
	if err != nil {
		t.Fatalf("grant: %v", err)
	}
	return id
}

// renewElsewhere rewrites the record of the lease the way a renewal through
// another kine does.
func renewElsewhere(ctx context.Context, t *testing.T, storage server.Backend, id int64) {
	t.Helper()
	record := stored(ctx, t, storage, id)
	if record == nil {
		t.Fatalf("no record of the lease %d to renew", id)
	}
	if _, _, renewed, err := storage.Update(ctx, record.Key, record.Value, record.ModRevision, 0); err != nil || !renewed {
		t.Fatalf("renewal of the lease %d: renewed %v, error %v", id, renewed, err)
	}
}

// A lease was renewed and the lessor has not seen the renewal: when its
// timer fires the delete does not go through, the lease stays and the timer
// is set again.
func TestExpiryIsConditional(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx := t.Context()
		storage := newStorage(t)
		lessor := New(unwatched{storage})
		go lessor.Run(ctx)
		start := time.Now()

		id := grant(ctx, t, lessor, 10)
		sleepUntil(t, start, 5*time.Second)
		renewElsewhere(ctx, t, storage, id)
		renewed := stored(ctx, t, storage, id).ModRevision

		// the timer of the grant fires at 10 s
		sleepUntil(t, start, 10*time.Second+time.Millisecond)
		record := stored(ctx, t, storage, id)
		if record == nil {
			t.Fatal("the lease is gone 10 s after its grant, 5 s after its renewal")
		}
		if record.ModRevision != renewed {
			t.Errorf("record of the lease is at the revision %d, want the revision %d of the renewal", record.ModRevision, renewed)
		}

		// the timer set again at 10 s fires at 20 s
		sleepUntil(t, start, 20*time.Second-time.Millisecond)
		if stored(ctx, t, storage, id) == nil {
			t.Error("the lease is gone before 20 s: the timer was not set for the whole time to live again")
		}
		sleepUntil(t, start, 20*time.Second+time.Millisecond)
		if stored(ctx, t, storage, id) != nil {
			t.Error("the lease is still there after 20 s: the timer was not set again")
		}
	})
}

// A lease granted by another kine is deleted later than a lease of this one
// with the same time to live, by the grace period: a tenth of the time to
// live and not less than 2 seconds, and what the lessor has drawn at its
// start on top.
func TestForeignLeaseWaitsGrace(t *testing.T) {
	const drawn = 300 * time.Millisecond

	for _, test := range []struct {
		name  string
		ttl   int64
		grace time.Duration
	}{
		{name: "a tenth of a long time to live", ttl: 60, grace: 6*time.Second + drawn},
		{name: "2 seconds for a short time to live", ttl: 5, grace: 2*time.Second + drawn},
	} {
		t.Run(test.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				ctx := t.Context()
				storage := newStorage(t)
				// the granter does not run: it is gone
				granter, lessor := New(storage), New(storage)
				lessor.jitter = drawn
				leases := map[string]int64{"granted elsewhere before the start": grant(ctx, t, granter, test.ttl)}
				go lessor.Run(ctx)
				synctest.Wait()
				start := time.Now()
				leases["granted elsewhere after the start"] = grant(ctx, t, granter, test.ttl)
				own := grant(ctx, t, lessor, test.ttl)
				ttl := time.Duration(test.ttl) * time.Second

				sleepUntil(t, start, ttl+time.Millisecond)
				if stored(ctx, t, storage, own) != nil {
					t.Error("the lease of the lessor itself is still there after its time to live")
				}
				for _, at := range []struct {
					after time.Duration
					there bool
				}{
					{after: ttl + test.grace - time.Millisecond, there: true},
					{after: ttl + test.grace + time.Millisecond, there: false},
				} {
					sleepUntil(t, start, at.after)
					for name, id := range leases {
						if there := stored(ctx, t, storage, id) != nil; there != at.there {
							t.Errorf("the lease %s: there %v after %s, want %v", name, there, at.after, at.there)
						}
					}
				}
			})
		})
	}
}

// A lease renewed through this lessor lives its time to live from the
// renewal, also when the event of the renewal does not come: the lessor
// does not wait for it, and does not try to end the lease before.
func TestRenewStartsTimeToLiveAtOnce(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx := t.Context()
		storage := newStorage(t)
		lessor := New(unwatched{storage})
		go lessor.Run(ctx)
		start := time.Now()

		id := grant(ctx, t, lessor, 10)
		sleepUntil(t, start, 5*time.Second)
		if ttl, err := lessor.Renew(ctx, id); err != nil || ttl != 10 {
			t.Fatalf("renewal: time to live %d, error %v, want 10", ttl, err)
		}

		sleepUntil(t, start, 15*time.Second-time.Millisecond)
		if stored(ctx, t, storage, id) == nil {
			t.Fatal("the lease is gone before 15 s, 10 s after its renewal")
		}
		sleepUntil(t, start, 15*time.Second+time.Millisecond)
		if stored(ctx, t, storage, id) != nil {
			t.Error("the lease is still there 10 s after its renewal: the time to live did not start at the renewal")
		}
	})
}

// eventFirst is a storage whose event of a new key reaches the watchers
// before the create returns to its caller.
type eventFirst struct {
	server.Backend
}

func (s eventFirst) Create(ctx context.Context, key string, value []byte, lease int64) (int64, error) {
	revision, err := s.Backend.Create(ctx, key, value, lease)
	synctest.Wait()
	return revision, err
}

// The lessor gets the event of its own grant before the grant returns: the
// lease is still its own and ends without the grace period.
func TestGrantSeenByWatchFirstIsOwn(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx := t.Context()
		storage := newStorage(t)
		lessor := New(eventFirst{storage})
		lessor.jitter = 300 * time.Millisecond
		go lessor.Run(ctx)
		synctest.Wait()
		start := time.Now()

		id := grant(ctx, t, lessor, 10)
		sleepUntil(t, start, 10*time.Second-time.Millisecond)
		if stored(ctx, t, storage, id) == nil {
			t.Fatal("the lease is gone before 10 s")
		}
		sleepUntil(t, start, 10*time.Second+time.Millisecond)
		if stored(ctx, t, storage, id) != nil {
			t.Error("the lease of the lessor itself is still there after 10 s: it waits the grace period")
		}
	})
}

// refusedOnce is a storage that refuses the first delete though the record
// is at the revision asked for, the way a storage does when its own write
// has failed halfway; it answers with the record as it is.
type refusedOnce struct {
	server.Backend
	refused bool
}

func (s *refusedOnce) Delete(ctx context.Context, key string, revision int64) (int64, *server.KeyValue, bool, error) {
	if s.refused {
		return s.Backend.Delete(ctx, key, revision)
	}
	s.refused = true
	current, record, err := s.Backend.Get(ctx, key, 0, false)
	return current, record, false, err
}

// The storage refuses to delete the record of a lease whose time is up and
// answers with the record at the very revision the lessor has asked for:
// nobody has renewed the lease. The lessor says so in the log and tries
// again in a second; the lease does not get its time to live once more.
func TestRefusedDeleteAtSameRevisionIsRetried(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx := t.Context()
		warnings := warningLog(t)
		inner := newStorage(t)
		lessor := New(unwatched{&refusedOnce{Backend: inner}})
		go lessor.Run(ctx)
		start := time.Now()

		id := grant(ctx, t, lessor, 10)
		granted := stored(ctx, t, inner, id).ModRevision
		sleepUntil(t, start, 10*time.Second+time.Millisecond)
		if stored(ctx, t, inner, id) == nil {
			t.Fatal("the lease is gone at 10 s: the storage has not refused the delete")
		}
		want := []string{fmt.Sprintf("Lease %d was not ended though its record is at the revision %d the delete asked for, next try in 1s", id, granted)}
		if diff := cmp.Diff(want, warnings()); diff != "" {
			t.Errorf("warnings after the refused delete (-want +got):\n%s", diff)
		}

		sleepUntil(t, start, 11*time.Second+time.Millisecond)
		if stored(ctx, t, inner, id) != nil {
			t.Error("the lease is still there at 11 s: the delete was not tried again a second after the refusal")
		}
	})
}

// silent is a storage that for a while does not answer at all, the way a
// database behind a dead connection does: a request sent then returns only
// when its context is done, also after the storage answers again.
type silent struct {
	server.Backend
	mute atomic.Bool
}

// hung tells whether the request gets no answer, after it has waited for the
// end of the context of such a request.
func (s *silent) hung(ctx context.Context) (bool, error) {
	if !s.mute.Load() {
		return false, nil
	}
	<-ctx.Done()
	return true, ctx.Err()
}

func (s *silent) Get(ctx context.Context, key string, revision int64, keysOnly bool) (int64, *server.KeyValue, error) {
	if hung, err := s.hung(ctx); hung {
		return 0, nil, err
	}
	return s.Backend.Get(ctx, key, revision, keysOnly)
}

func (s *silent) Delete(ctx context.Context, key string, revision int64) (int64, *server.KeyValue, bool, error) {
	if hung, err := s.hung(ctx); hung {
		return 0, nil, false, err
	}
	return s.Backend.Delete(ctx, key, revision)
}

func (s *silent) List(ctx context.Context, key, end string, limit, revision int64, keysOnly bool) (int64, []*server.KeyValue, error) {
	if hung, err := s.hung(ctx); hung {
		return 0, nil, err
	}
	return s.Backend.List(ctx, key, end, limit, revision, keysOnly)
}

// The storage does not answer over the end of a lease. The lessor
// gives a question about the lease up after 10 seconds and asks again a
// second later: once the storage answers, the lease has its 5 seconds for a
// renewal and is ended. A request without a deadline would wait for ever
// and no lease of this kine would end any more.
func TestExpiryGivesUpSilentStorage(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx := t.Context()
		inner := newStorage(t)
		storage := &silent{Backend: inner}
		lessor := New(unwatched{storage})
		go lessor.Run(ctx)
		start := time.Now()
		id := grant(ctx, t, lessor, 10)

		// the probe sent at 6 s and the questions at 11 s and 22 s get no answer
		sleepUntil(t, start, 5*time.Second)
		storage.mute.Store(true)
		sleepUntil(t, start, 25*time.Second)
		storage.mute.Store(false)
		sleepUntil(t, start, 38*time.Second-time.Millisecond)
		if stored(ctx, t, inner, id) == nil {
			t.Fatal("the lease is gone before 38 s: the question sent at 22 s is given up at 32 s and sent again at 33 s, and the lease has 5 s from its answer")
		}
		sleepUntil(t, start, 38*time.Second+time.Millisecond)
		if stored(ctx, t, inner, id) != nil {
			t.Error("the lease is still there after 38 s: the lessor waits for the answer the storage never gave")
		}
	})
}
