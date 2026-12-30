package lease

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/google/go-cmp/cmp"
	"github.com/k3s-io/kine/pkg/server"
)

// runLessor runs a new lessor on the storage. It draws no jitter: a lease
// granted elsewhere waits for the grace period alone.
func runLessor(ctx context.Context, storage *outage) *Lessor {
	lessor := New(storage)
	lessor.jitter = 0
	go lessor.Run(ctx)
	synctest.Wait()
	return lessor
}

// downFor has the storage down from one time after the start to another.
func downFor(t *testing.T, storage *outage, start time.Time, from, to time.Duration) {
	t.Helper()
	sleepUntil(t, start, from)
	storage.down.Store(true)
	sleepUntil(t, start, to)
	storage.down.Store(false)
}

// wantWindowAfter checks that the lease nobody renews is there until 5 s
// after the storage is back, and is gone a second later: the lessor may
// learn a second late that the storage answers.
func wantWindowAfter(ctx context.Context, t *testing.T, storage server.Backend, start time.Time, back time.Duration, id int64) {
	t.Helper()
	sleepUntil(t, start, back+5*time.Second)
	if stored(ctx, t, storage, id) == nil {
		t.Fatalf("the lease is gone before %s, 5 s after the storage is back", back+5*time.Second)
	}
	sleepUntil(t, start, back+6*time.Second)
	if stored(ctx, t, storage, id) != nil {
		t.Errorf("the lease is still there %s after the start, 6 s after the storage is back", back+6*time.Second)
	}
}

// The storage is back a moment before the time of a lease is up. The lessor
// had nothing to end during the outage, but the holder of the lease could
// not renew it: the lease has 5 s from the return of the storage.
func TestLeaseHasWindowWhenItsTimeComesRightAfterOutage(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx := t.Context()
		storage := &outage{Backend: newStorage(t)}
		lessor := runLessor(ctx, storage)
		start := time.Now()
		id := grant(ctx, t, lessor, 10)
		const back = 9900 * time.Millisecond
		downFor(t, storage, start, 3*time.Second, back)
		wantWindowAfter(ctx, t, storage.Backend, start, back, id)
	})
}

// twoLessorsInOutage runs two lessors on one storage, which is down from 3 s
// to 11.9 s, and a lease of 10 s granted by the first. The second ends it at
// 12 s, after its grace period, unless it knows of the outage.
func twoLessorsInOutage(ctx context.Context, t *testing.T) (second *Lessor, storage *outage, start time.Time, id int64) {
	t.Helper()
	storage = &outage{Backend: newStorage(t)}
	first := runLessor(ctx, storage)
	second = runLessor(ctx, storage)
	start = time.Now()
	id = grant(ctx, t, first, 10)
	downFor(t, storage, start, 3*time.Second, 11900*time.Millisecond)
	return second, storage, start, id
}

// Two lessors lose the storage. The granter has tried to end the lease
// during the outage and leaves it time for a renewal; the other one, whose
// time comes right after the outage, leaves it the same time.
func TestOtherLessorLeavesWindowAfterOutage(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx := t.Context()
		_, storage, start, id := twoLessorsInOutage(ctx, t)
		wantWindowAfter(ctx, t, storage.Backend, start, 11900*time.Millisecond, id)
	})
}

// A client that lives renews its lease half a second after the storage is
// back, through the lessor that has not granted it, and keeps it.
func TestLeaseRenewedRightAfterOutageIsKeptByBothLessors(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx := t.Context()
		second, storage, start, id := twoLessorsInOutage(ctx, t)
		sleepUntil(t, start, 12400*time.Millisecond)
		if ttl, err := second.Renew(ctx, id); err != nil || ttl != 10 {
			t.Fatalf("renewal at 12.4 s: time to live %d, error %v; want 10", ttl, err)
		}
		// 10 s from the renewal
		sleepUntil(t, start, 22400*time.Millisecond-time.Millisecond)
		if stored(ctx, t, storage.Backend, id) == nil {
			t.Error("the lease renewed at 12.4 s is gone before 22.4 s")
		}
	})
}

// The storage is back two seconds before the time of a lease is up, and the
// lessor has seen that. The lease is not ended when its time comes: its
// holder has had 2 s for a renewal, not 5.
func TestLeaseHasWholeWindowWhenOutageIsOverBeforeItsTime(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx := t.Context()
		storage := &outage{Backend: newStorage(t)}
		lessor := runLessor(ctx, storage)
		start := time.Now()
		id := grant(ctx, t, lessor, 10)
		const back = 7900 * time.Millisecond
		downFor(t, storage, start, 3*time.Second, back)
		wantWindowAfter(ctx, t, storage.Backend, start, back, id)
	})
}

// closing is a storage that answers every request but closes every watch
// after a while.
type closing struct {
	server.Backend
	after time.Duration
}

func (s closing) Watch(ctx context.Context, _ int64) server.WatchResult {
	events := make(chan server.EventBatch)
	go func() {
		defer close(events)
		select {
		case <-ctx.Done():
		case <-time.After(s.after):
		}
	}()
	return server.WatchResult{Eventc: events, Errorc: make(chan error)}
}

// The storage answers every request and closes every watch half a second
// after its start. That keeps nobody from renewing a lease, so it is no
// outage: a dead lease is ended at its time, and not kept for ever by one
// closed watch after another.
func TestClosedWatchIsNoOutage(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx := t.Context()
		storage := newStorage(t)
		lessor := New(closing{Backend: storage, after: 500 * time.Millisecond})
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
			t.Error("the lease is still there after 10 s, its time to live")
		}
	})
}

// readOnly is a storage that for a while answers reads and fails writes, as
// a database does that has become a standby.
type readOnly struct {
	server.Backend
	on atomic.Bool
}

func (s *readOnly) Update(ctx context.Context, key string, value []byte, revision, lease int64) (int64, *server.KeyValue, bool, error) {
	if s.on.Load() {
		return 0, nil, false, errDown
	}
	return s.Backend.Update(ctx, key, value, revision, lease)
}

// The storage answers reads and fails writes until a moment before the time
// of a lease is up. The probe finds nothing wrong, the renewal of the client
// fails: that is an outage too, and the lease has 5 s from its end.
func TestFailedRenewalCountsAsOutage(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx := t.Context()
		storage := &readOnly{Backend: newStorage(t)}
		lessor := New(storage)
		go lessor.Run(ctx)
		synctest.Wait()
		start := time.Now()
		id := grant(ctx, t, lessor, 10)
		sleepUntil(t, start, 3*time.Second)
		storage.on.Store(true)
		sleepUntil(t, start, 9500*time.Millisecond)
		if _, err := lessor.Renew(ctx, id); !errors.Is(err, errDown) {
			t.Fatalf("renewal while writes fail: error %v, want %v", err, errDown)
		}
		const back = 9900 * time.Millisecond
		sleepUntil(t, start, back)
		storage.on.Store(false)
		wantWindowAfter(ctx, t, storage.Backend, start, back, id)
	})
}

// The first lessor alone loses its link to the storage, from 3 s to 11.9 s.
// The lease it has granted can be renewed through the second one all the
// while, so the second ends it at its ordinary time: 10 s and the grace
// period of 2 s.
func TestLessorWithoutOutageEndsLeaseAtItsTime(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx := t.Context()
		inner := newStorage(t)
		link := &outage{Backend: inner}
		first := runLessor(ctx, link)
		runLessor(ctx, &outage{Backend: inner})
		start := time.Now()
		id := grant(ctx, t, first, 10)
		downFor(t, link, start, 3*time.Second, 11900*time.Millisecond)
		sleepUntil(t, start, 12*time.Second-time.Millisecond)
		if stored(ctx, t, inner, id) == nil {
			t.Fatal("the lease is gone before 12 s")
		}
		sleepUntil(t, start, 12*time.Second+time.Millisecond)
		if stored(ctx, t, inner, id) != nil {
			t.Error("the lease is still there after 12 s: the second lessor has seen no outage")
		}
	})
}

// The storage does not refuse the requests of the outage but leaves them
// without an answer. The probe is given up in time for the lease to have
// its 5 s from the return of the storage, and no more than a second above.
func TestSilentStorageCountsAsOutage(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx := t.Context()
		inner := newStorage(t)
		storage := &silent{Backend: inner}
		lessor := New(storage)
		go lessor.Run(ctx)
		synctest.Wait()
		start := time.Now()
		id := grant(ctx, t, lessor, 10)
		sleepUntil(t, start, 3*time.Second)
		storage.mute.Store(true)
		const back = 9900 * time.Millisecond
		sleepUntil(t, start, back)
		storage.mute.Store(false)
		wantWindowAfter(ctx, t, inner, start, back, id)
	})
}

// timedReads is a storage that takes down the time of every read of a key.
type timedReads struct {
	server.Backend
	at []time.Time
}

func (s *timedReads) Get(ctx context.Context, key string, revision int64, keysOnly bool) (int64, *server.KeyValue, error) {
	s.at = append(s.at, time.Now())
	return s.Backend.Get(ctx, key, revision, keysOnly)
}

// The lessor reads nothing while no lease is within 5 s of its time, and one
// key a second from then on. The lease is ended by a delete at 30 s.
func TestProbeOnlyNearTheTimeOfLease(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx := t.Context()
		storage := &timedReads{Backend: newStorage(t)}
		lessor := New(storage)
		go lessor.Run(ctx)
		synctest.Wait()
		start := time.Now()
		grant(ctx, t, lessor, 30)
		sleepUntil(t, start, 45*time.Second)
		var got []time.Duration
		for _, at := range storage.at {
			got = append(got, at.Sub(start))
		}
		want := []time.Duration{25 * time.Second, 26 * time.Second, 27 * time.Second, 28 * time.Second, 29 * time.Second}
		if diff := cmp.Diff(want, got); diff != "" {
			t.Errorf("reads of the storage, after the grant of the lease (-want +got):\n%s", diff)
		}
	})
}

// A renewal comes between the moment the lease is taken for ended and the
// moment its end is put off after an outage. The lease keeps the time of the
// renewal: 60 s from it, and not the rest of the 5 s after the outage.
func TestHoldLeavesRenewedLeaseItsTime(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx := t.Context()
		lessor := New(newStorage(t))
		id := grant(ctx, t, lessor, 60)
		taken := expiring{id: id, revision: lessor.leases[id].revision}
		lessor.storageFailed(ctx, errDown)
		if _, err := lessor.Renew(ctx, id); err != nil {
			t.Fatal(err)
		}
		if !lessor.hold(taken) {
			t.Error("the lease is not held right after the outage")
		}
		if left := time.Until(lessor.leases[id].deadline); left != 60*time.Second {
			t.Errorf("the renewed lease has %s left, want 60s", left)
		}
	})
}

// slowReads is a storage that takes 6 s for the read of one key: every probe
// of the lessor is given up.
type slowReads struct {
	server.Backend
}

func (s slowReads) Get(ctx context.Context, key string, revision int64, keysOnly bool) (int64, *server.KeyValue, error) {
	select {
	case <-time.After(6 * time.Second):
	case <-ctx.Done():
		return 0, nil, ctx.Err()
	}
	return s.Backend.Get(ctx, key, revision, keysOnly)
}

// A storage that slow counts as down before every end of the lease. The lease
// nobody renews is ended all the same, when it was given its 5 s three times.
func TestSlowStorageDoesNotKeepDeadLeaseForever(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx := t.Context()
		inner := newStorage(t)
		lessor := New(slowReads{inner})
		go lessor.Run(ctx)
		synctest.Wait()
		id := grant(ctx, t, lessor, 10)
		time.Sleep(10*time.Second - time.Millisecond)
		if stored(ctx, t, inner, id) == nil {
			t.Fatal("the lease is gone before its time")
		}
		time.Sleep(time.Minute)
		if stored(ctx, t, inner, id) != nil {
			t.Error("the lease nobody renews is there a minute after its time")
		}
	})
}
