package lease

import (
	"context"
	"errors"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/google/go-cmp/cmp"
	"github.com/k3s-io/kine/pkg/server"
	"github.com/sirupsen/logrus"
	logtest "github.com/sirupsen/logrus/hooks/test"
	"go.uber.org/goleak"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func TestMain(m *testing.M) {
	goleak.VerifyTestMain(m)
}

// brokenWatch is a storage whose first watch is the given one; the later
// ones are watches of the storage.
type brokenWatch struct {
	server.Backend
	mu    sync.Mutex
	first *server.WatchResult
}

func (s *brokenWatch) Watch(ctx context.Context, revision int64) server.WatchResult {
	s.mu.Lock()
	first := s.first
	s.first = nil
	s.mu.Unlock()
	if first != nil {
		return *first
	}
	return s.Backend.Watch(ctx, revision)
}

// The watch of the storage fails with the compaction error: the lessor
// lists the leases again and goes on ending them. The same when the watch
// ends another way.
func TestFeedRestartsAfterCompaction(t *testing.T) {
	failed := make(chan error, 1)
	failed <- server.ErrCompacted
	closed := make(chan server.EventBatch)
	close(closed)

	for _, test := range []struct {
		name  string
		watch server.WatchResult
	}{
		{name: "the start of the watch is compacted", watch: server.WatchResult{CompactRevision: 5, Eventc: make(chan server.EventBatch), Errorc: make(chan error)}},
		{name: "the watch fails", watch: server.WatchResult{Eventc: make(chan server.EventBatch), Errorc: failed}},
		{name: "the watch is closed", watch: server.WatchResult{Eventc: closed, Errorc: make(chan error)}},
	} {
		t.Run(test.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				ctx := t.Context()
				storage := newStorage(t)
				granter, lessor := New(storage), New(&brokenWatch{Backend: storage, first: &test.watch})
				lessor.jitter = 0
				go lessor.Run(ctx)
				synctest.Wait()
				start := time.Now()

				// the watch has ended: the lessor finds this lease when it
				// lists again, a second later
				listed := grant(ctx, t, granter, 10)
				sleepUntil(t, start, 5*time.Second)
				// and this one by the new watch
				watched := grant(ctx, t, granter, 10)

				// 10 s and the grace period of 2 s after they were seen
				for _, at := range []struct {
					after           time.Duration
					listed, watched bool
				}{
					{after: 13*time.Second - time.Millisecond, listed: true, watched: true},
					{after: 13*time.Second + time.Millisecond, listed: false, watched: true},
					{after: 17*time.Second - time.Millisecond, listed: false, watched: true},
					{after: 17*time.Second + time.Millisecond, listed: false, watched: false},
				} {
					sleepUntil(t, start, at.after)
					if there := stored(ctx, t, storage, listed) != nil; there != at.listed {
						t.Errorf("the lease granted while the watch was down: there %v after %s, want %v", there, at.after, at.listed)
					}
					if there := stored(ctx, t, storage, watched) != nil; there != at.watched {
						t.Errorf("the lease granted after the watch was up again: there %v after %s, want %v", there, at.after, at.watched)
					}
				}
			})
		})
	}
}

// A lease is in the storage and no event of it came: after the reconcile it
// is known to the lessor and ends in its time. The reconcile is once a
// minute.
func TestReconcileFindsMissedLease(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx := t.Context()
		storage := newStorage(t)
		granter, lessor := New(storage), New(unwatched{storage})
		lessor.jitter = 0
		go lessor.Run(ctx)
		synctest.Wait()
		start := time.Now()

		sleepUntil(t, start, 5*time.Second)
		id := grant(ctx, t, granter, 10)

		// found at 60 s, ended 10 s and the grace period of 2 s later
		sleepUntil(t, start, 72*time.Second-time.Millisecond)
		if stored(ctx, t, storage, id) == nil {
			t.Fatal("the lease is gone before 72 s: it was found before the reconcile, or ended early")
		}
		sleepUntil(t, start, 72*time.Second+time.Millisecond)
		if stored(ctx, t, storage, id) != nil {
			t.Error("the lease is still there after 72 s: the reconcile has not found it")
		}
	})
}

// After the context of Run is cancelled no goroutine of the lessor is left
// (goleak).
func TestRunStopsOnContextCancel(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		storage := newStorage(t)
		lessor := New(storage)
		// the storage has goroutines of its own, they end with the test
		synctest.Wait()
		before := goleak.IgnoreCurrent()

		ctx, cancel := context.WithCancel(t.Context())
		stopped := make(chan struct{})
		go func() {
			defer close(stopped)
			lessor.Run(ctx)
		}()
		// a lease in the queue, one that is being ended and a watch that is open
		grant(ctx, t, lessor, 1)
		grant(ctx, t, lessor, 60)
		time.Sleep(time.Second)
		cancel()

		select {
		case <-stopped:
		case <-time.After(time.Minute):
			t.Fatal("Run has not returned a minute after its context was cancelled")
		}
		synctest.Wait()
		if err := goleak.Find(before); err != nil {
			t.Errorf("goroutines left after Run has returned: %v", err)
		}
	})
}

// A lease was ended through another kine and no event of it came: until the
// reconcile it counts as live, after it its place under the limit of live
// leases is free.
func TestReconcileForgetsLeaseEndedUnseen(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx := t.Context()
		storage := newStorage(t)
		lessor := New(unwatched{storage})
		lessor.limit = 1
		go lessor.Run(ctx)
		synctest.Wait()
		start := time.Now()

		id := grant(ctx, t, lessor, 3600)
		if err := New(storage).Revoke(ctx, id); err != nil {
			t.Fatalf("revoke through another kine: %v", err)
		}

		sleepUntil(t, start, time.Minute-time.Millisecond)
		if _, err := lessor.Grant(ctx, 3600); status.Code(err) != codes.ResourceExhausted {
			t.Errorf("grant before the reconcile: error %v, want the code ResourceExhausted", err)
		}
		sleepUntil(t, start, time.Minute+time.Millisecond)
		if _, err := lessor.Grant(ctx, 3600); err != nil {
			t.Errorf("grant after the reconcile: %v", err)
		}
	})
}

// errorLog collects what is logged as an error until the end of the test.
func errorLog(t *testing.T) func() []string {
	t.Helper()
	return logOf(t, func(level logrus.Level) bool { return level <= logrus.ErrorLevel })
}

// warningLog collects what is logged as a warning until the end of the test.
func warningLog(t *testing.T) func() []string {
	t.Helper()
	return logOf(t, func(level logrus.Level) bool { return level == logrus.WarnLevel })
}

// logOf collects what is logged at the wanted levels until the end of the
// test.
func logOf(t *testing.T, wanted func(logrus.Level) bool) func() []string {
	t.Helper()
	logger := logrus.StandardLogger()
	before := logger.ReplaceHooks(logrus.LevelHooks{})
	hook := logtest.NewLocal(logger)
	t.Cleanup(func() { logger.ReplaceHooks(before) })
	return func() []string {
		var messages []string
		for _, entry := range hook.AllEntries() {
			if wanted(entry.Level) {
				messages = append(messages, entry.Message)
			}
		}
		return messages
	}
}

// The record of a lease does not hold a time to live: the lessor logs the
// number of the lease and the error once for a write of the record, not at
// every reconcile, and goes on ending the other leases.
func TestBrokenRecordIsLoggedOnce(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const broken = server.FirstLeaseID + 7
		ctx := t.Context()
		logged := errorLog(t)
		storage := newStorage(t)
		created, err := storage.Create(ctx, recordKey(broken), []byte("soon"), 0)
		if err != nil {
			t.Fatalf("writing the broken record: %v", err)
		}
		good := grant(ctx, t, New(storage), 10)
		lessor := New(unwatched{storage})
		lessor.jitter = 0
		go lessor.Run(ctx)
		synctest.Wait()
		start := time.Now()

		// the list at the start and three reconciles
		sleepUntil(t, start, 3*time.Minute+time.Millisecond)
		if stored(ctx, t, storage, good) != nil {
			t.Error("the lease next to the broken record was not ended")
		}
		if stored(ctx, t, storage, broken) == nil {
			t.Error("the broken record was deleted")
		}
		want := []string{`Lease 1073741831 is not kept: lease record /kine/leases/1073741831 does not hold a time to live: "soon"`}
		if diff := cmp.Diff(want, logged()); diff != "" {
			t.Errorf("errors logged in three minutes (-want +got):\n%s", diff)
		}

		if _, _, written, err := storage.Update(ctx, recordKey(broken), []byte("later"), created, 0); err != nil || !written {
			t.Fatalf("writing the broken record again: written %v, error %v", written, err)
		}
		sleepUntil(t, start, 5*time.Minute+time.Millisecond)
		want = append(want, `Lease 1073741831 is not kept: lease record /kine/leases/1073741831 does not hold a time to live: "later"`)
		if diff := cmp.Diff(want, logged()); diff != "" {
			t.Errorf("errors logged after another write of the record (-want +got):\n%s", diff)
		}
	})
}

// lateRow is a storage shared by several kine, at a moment when the row of
// one lease has its revision and is not committed yet: one list, the one
// with the given number, does not have the record of that lease, though the
// revision of the list is above it. The settled revision is the one before
// that row. Nothing else tells the lessor of the lease but the events from
// the settled revision on.
type lateRow struct {
	server.Backend

	mu       sync.Mutex
	settled  int64
	late     string
	lists    int
	hiddenAt int
}

func (s *lateRow) List(ctx context.Context, key, end string, limit, revision int64, keysOnly bool) (int64, []*server.KeyValue, error) {
	rev, records, err := s.Backend.List(ctx, key, end, limit, revision, keysOnly)
	s.mu.Lock()
	defer s.mu.Unlock()
	s.lists++
	if s.lists == s.hiddenAt {
		records = slices.DeleteFunc(records, func(record *server.KeyValue) bool { return record.Key == s.late })
	}
	return rev, records, err
}

func (s *lateRow) SettledRevision(context.Context) (int64, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.settled, nil
}

func (s *lateRow) WaitSettled(context.Context, int64) error { return nil }

// A lease whose row was not committed yet when the lessor listed the
// leases, below the revision of the list, is not lost: the lessor watches
// from the settled revision, and does not take a lease it knows for ended
// because a list above the settled revision does not have it.
func TestLeaseBelowListRevisionIsNotLost(t *testing.T) {
	t.Run("granted by another kine, missing in the first list", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			ctx := t.Context()
			storage := newStorage(t)
			settled, err := storage.CurrentRevision(ctx)
			if err != nil {
				t.Fatal(err)
			}
			granter := New(storage)
			late := grant(ctx, t, granter, 10)
			// moves the revision of the list above the late row
			grant(ctx, t, granter, 3600)
			lessor := New(&lateRow{Backend: storage, settled: settled, late: recordKey(late), hiddenAt: 1})
			lessor.jitter = 0
			go lessor.Run(ctx)
			synctest.Wait()
			start := time.Now()

			// 10 s and the grace period of 2 s
			sleepUntil(t, start, 12*time.Second-time.Millisecond)
			if stored(ctx, t, storage, late) == nil {
				t.Fatal("the lease is gone before 12 s")
			}
			sleepUntil(t, start, 12*time.Second+time.Millisecond)
			if stored(ctx, t, storage, late) != nil {
				t.Error("the lease is still there after 12 s: its event below the revision of the list was not read")
			}
		})
	})

	t.Run("granted by the lessor, missing in the reconcile", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			ctx := t.Context()
			storage := newStorage(t)
			// no event tells of the lease again after the lessor forgot it
			shared := &lateRow{Backend: unwatched{storage}, hiddenAt: 2}
			lessor := New(shared)
			go lessor.Run(ctx)
			synctest.Wait()
			start := time.Now()

			sleepUntil(t, start, 50*time.Second)
			settled, err := storage.CurrentRevision(ctx)
			if err != nil {
				t.Fatal(err)
			}
			late := grant(ctx, t, lessor, 20)
			grant(ctx, t, New(storage), 3600)
			shared.mu.Lock()
			shared.settled, shared.late = settled, recordKey(late)
			shared.mu.Unlock()

			// the reconcile at 60 s does not have the lease
			sleepUntil(t, start, 70*time.Second-time.Millisecond)
			if stored(ctx, t, storage, late) == nil {
				t.Fatal("the lease is gone before 70 s")
			}
			sleepUntil(t, start, 70*time.Second+time.Millisecond)
			if stored(ctx, t, storage, late) != nil {
				t.Error("the lease is still there after 70 s, 20 s after its grant: the lessor forgot it at the reconcile")
			}
		})
	})
}

// outage is a storage that is down for a while: its requests fail then. A
// watch that is open stays open and silent.
type outage struct {
	server.Backend
	down atomic.Bool
}

var errDown = errors.New("storage is down")

func (s *outage) List(ctx context.Context, key, end string, limit, revision int64, keysOnly bool) (int64, []*server.KeyValue, error) {
	if s.down.Load() {
		return 0, nil, errDown
	}
	return s.Backend.List(ctx, key, end, limit, revision, keysOnly)
}

func (s *outage) Get(ctx context.Context, key string, revision int64, keysOnly bool) (int64, *server.KeyValue, error) {
	if s.down.Load() {
		return 0, nil, errDown
	}
	return s.Backend.Get(ctx, key, revision, keysOnly)
}

func (s *outage) Update(ctx context.Context, key string, value []byte, revision, lease int64) (int64, *server.KeyValue, bool, error) {
	if s.down.Load() {
		return 0, nil, false, errDown
	}
	return s.Backend.Update(ctx, key, value, revision, lease)
}

func (s *outage) Delete(ctx context.Context, key string, revision int64) (int64, *server.KeyValue, bool, error) {
	if s.down.Load() {
		return 0, nil, false, errDown
	}
	return s.Backend.Delete(ctx, key, revision)
}

func (s *outage) Watch(ctx context.Context, revision int64) server.WatchResult {
	if s.down.Load() {
		failed := make(chan error, 1)
		failed <- errDown
		return server.WatchResult{Eventc: make(chan server.EventBatch), Errorc: failed}
	}
	return s.Backend.Watch(ctx, revision)
}

// The storage is down for a while: the lessor does not stop. A lease whose
// time came meanwhile could not be renewed either, so it is not ended when
// the storage is back but 5 seconds after the lessor has got an answer
// again, the time for its holder to renew it. A lease granted later is
// followed and ended as before.
func TestLessorOutlastsStorageOutage(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx := t.Context()
		inner := newStorage(t)
		storage := &outage{Backend: inner}
		lessor := New(storage)
		lessor.jitter = 0
		go lessor.Run(ctx)
		synctest.Wait()
		start := time.Now()
		own := grant(ctx, t, lessor, 60)

		// down over the end of the lease at 60 s and over the reconcile
		sleepUntil(t, start, 55*time.Second)
		storage.down.Store(true)
		sleepUntil(t, start, 90*time.Second)
		if stored(ctx, t, inner, own) == nil {
			t.Fatal("the lease was ended while the storage was down")
		}
		sleepUntil(t, start, 90*time.Second+500*time.Millisecond)
		storage.down.Store(false)
		// the lessor asks at 91 s and gets an answer: 5 s from then
		sleepUntil(t, start, 96*time.Second-time.Millisecond)
		if stored(ctx, t, inner, own) == nil {
			t.Fatal("the lease is gone before 96 s: it had no 5 s for a renewal after the storage was back")
		}
		sleepUntil(t, start, 96*time.Second+time.Millisecond)
		if stored(ctx, t, inner, own) != nil {
			t.Error("the lease is still there after 96 s, 5 s after the storage answered again")
		}

		sleepUntil(t, start, 100*time.Second)
		foreign := grant(ctx, t, New(inner), 10)
		// 10 s and the grace period of 2 s
		sleepUntil(t, start, 112*time.Second-time.Millisecond)
		if stored(ctx, t, inner, foreign) == nil {
			t.Fatal("the lease granted after the outage is gone before 112 s")
		}
		sleepUntil(t, start, 112*time.Second+time.Millisecond)
		if stored(ctx, t, inner, foreign) != nil {
			t.Error("the lease granted after the outage is still there after 112 s: the lessor does not follow the storage any more")
		}
	})
}

// The storage does not answer the list of the reconcile. The lessor gives
// the request up after 10 seconds and reads the leases again a second
// later: a lease granted elsewhere meanwhile is taken and ended in its
// time. A list without a deadline would wait for ever.
func TestFeedGivesUpSilentStorage(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx := t.Context()
		inner := newStorage(t)
		storage := &silent{Backend: inner}
		lessor := New(unwatched{storage})
		lessor.jitter = 0
		go lessor.Run(ctx)
		synctest.Wait()
		start := time.Now()

		// the list of the reconcile at 60 s gets no answer
		sleepUntil(t, start, 30*time.Second)
		storage.mute.Store(true)
		sleepUntil(t, start, 65*time.Second)
		storage.mute.Store(false)
		foreign := grant(ctx, t, New(inner), 10)

		// given up at 70 s, read again at 71 s; 10 s and the grace period of 2 s
		sleepUntil(t, start, 83*time.Second-time.Millisecond)
		if stored(ctx, t, inner, foreign) == nil {
			t.Fatal("the lease is gone before 83 s")
		}
		sleepUntil(t, start, 83*time.Second+time.Millisecond)
		if stored(ctx, t, inner, foreign) != nil {
			t.Error("the lease is still there after 83 s: the lessor waits for the list the storage never answered")
		}
	})
}
