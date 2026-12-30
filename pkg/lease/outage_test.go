package lease

import (
	"context"
	"strings"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/google/go-cmp/cmp"
	"github.com/k3s-io/kine/pkg/server"
	"github.com/sirupsen/logrus"
)

// countedOutage is a storage that is down for a while, and counts the
// requests for a key it is asked meanwhile.
type countedOutage struct {
	*outage
	requests atomic.Int64
}

func (s *countedOutage) Get(ctx context.Context, key string, revision int64, keysOnly bool) (int64, *server.KeyValue, error) {
	if s.down.Load() {
		s.requests.Add(1)
	}
	return s.outage.Get(ctx, key, revision, keysOnly)
}

func (s *countedOutage) Delete(ctx context.Context, key string, revision int64) (int64, *server.KeyValue, bool, error) {
	if s.down.Load() {
		s.requests.Add(1)
	}
	return s.outage.Delete(ctx, key, revision)
}

// The storage is down for a minute, over the time of three leases, over the
// look at the three keys of a lease ended elsewhere, and over a reconcile.
// The log has one warning for the whole outage and one line when it is
// over, not a line for every lease and key at every try. The lessor asks
// the storage once a second about the leases whose time is up and once a
// second about the lease of the keys, not once for every lease and key:
// one failed end of a lease puts off the other two. The keys are deleted within a second
// after the storage is back, and the leases 5 seconds after its first
// answer: nobody could renew them meanwhile.
func TestStorageOutageIsReportedOnceAndAskedOncePerSecond(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx := t.Context()
		logged := logOf(t, func(level logrus.Level) bool { return level == logrus.WarnLevel || level == logrus.InfoLevel })
		// the lines of the lessor, without the ones of the storage of the test
		lines := func() []string {
			var lines []string
			for _, line := range logged() {
				if strings.HasPrefix(line, "The storage ") {
					lines = append(lines, line)
				}
			}
			return lines
		}
		inner := newStorage(t)
		storage := &countedOutage{outage: &outage{Backend: inner}}
		lessor := New(storage)
		lessor.jitter = 0
		go lessor.Run(ctx)
		synctest.Wait()
		start := time.Now()

		leases := []int64{grant(ctx, t, lessor, 10), grant(ctx, t, lessor, 10), grant(ctx, t, lessor, 10)}
		orphaned := grant(ctx, t, lessor, 300)
		keys := []string{"/locks/a", "/locks/b", "/locks/c"}
		for _, key := range keys {
			putUnder(ctx, t, inner, key, orphaned)
		}
		sleepUntil(t, start, 4*time.Second)
		endElsewhere(ctx, t, inner, orphaned)
		sleepUntil(t, start, 5*time.Second)
		storage.down.Store(true)

		sleepUntil(t, start, 64*time.Second+500*time.Millisecond)
		// the lease of the keys from 6 s to 64 s: 59 questions; the leases
		// from 10 s to 64 s: 55 questions; the probes from 6 s to 9 s: 4
		if requests := storage.requests.Load(); requests != 118 {
			t.Errorf("%d requests were sent to the storage while it was down, want 118", requests)
		}
		const back = "The storage answers the lessor again after 59s"
		want := []string{"The storage has failed a request of the lessor: leases are not ended and their keys are not deleted until it answers, it is asked again every 1s: storage is down"}
		if diff := cmp.Diff(want, lines()); diff != "" {
			t.Errorf("log of the outage (-want +got):\n%s", diff)
		}

		storage.down.Store(false)
		sleepUntil(t, start, 65*time.Second+time.Millisecond)
		wantKeys(ctx, t, inner, false, "a second after the storage is back", keys...)
		// asked at 65 s, the first answer: 5 s from then
		for _, id := range leases {
			wantKeys(ctx, t, inner, true, "a second after the storage is back", recordKey(id))
		}
		sleepUntil(t, start, 70*time.Second+time.Millisecond)
		for _, id := range leases {
			wantKeys(ctx, t, inner, false, "5 s after the first answer of the storage", recordKey(id))
		}
		if diff := cmp.Diff(append(want, back), lines()); diff != "" {
			t.Errorf("log after the outage (-want +got):\n%s", diff)
		}
	})
}

// This kine loses the storage for a while, and the holder of a lease goes
// on renewing it through another kine. When the storage is back the lessor
// tries to end the lease whose time came meanwhile: the try is refused by
// the renewal, and the holder has the whole time to live from then to
// renew again.
func TestLeaseRenewedElsewhereDuringOutageGetsWholeTimeToLive(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx := t.Context()
		inner := newStorage(t)
		storage := &outage{Backend: inner}
		lessor := New(unwatched{storage})
		go lessor.Run(ctx)
		synctest.Wait()
		start := time.Now()

		id := grant(ctx, t, lessor, 10)
		sleepUntil(t, start, 5*time.Second)
		storage.down.Store(true)
		sleepUntil(t, start, 8*time.Second)
		renewElsewhere(ctx, t, inner, id)
		sleepUntil(t, start, 14*time.Second)
		renewElsewhere(ctx, t, inner, id)
		sleepUntil(t, start, 15*time.Second+500*time.Millisecond)
		storage.down.Store(false)

		// the try at 16 s finds the renewal: 10 s from then
		sleepUntil(t, start, 26*time.Second-time.Millisecond)
		if stored(ctx, t, inner, id) == nil {
			t.Fatal("the lease renewed during the outage is gone before 26 s")
		}
		sleepUntil(t, start, 26*time.Second+time.Millisecond)
		if stored(ctx, t, inner, id) != nil {
			t.Error("the lease is still there after 26 s")
		}
	})
}

// outageOverDeadline grants a lease of 60 s and has the storage down from
// 55 s to 90.5 s. The lessor gets its first answer at 91 s, so the lease
// has until 96 s to be renewed.
func outageOverDeadline(ctx context.Context, t *testing.T) (lessor *Lessor, storage *outage, start time.Time, id int64) {
	t.Helper()
	storage = &outage{Backend: newStorage(t)}
	lessor = New(storage)
	lessor.jitter = 0
	go lessor.Run(ctx)
	synctest.Wait()
	start = time.Now()
	id = grant(ctx, t, lessor, 60)
	sleepUntil(t, start, 55*time.Second)
	storage.down.Store(true)
	sleepUntil(t, start, 90*time.Second+500*time.Millisecond)
	storage.down.Store(false)
	return lessor, storage, start, id
}

// The storage was down over the end of a lease, and its holder, who could
// not renew it meanwhile, renews it a second and a half after the storage is
// back, as a living client does. The lease is not ended: it has its whole
// time to live from the renewal.
func TestLeaseRenewedAfterOutageIsKept(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx := t.Context()
		lessor, storage, start, id := outageOverDeadline(ctx, t)
		sleepUntil(t, start, 92*time.Second)
		if ttl, err := lessor.Renew(ctx, id); err != nil || ttl != 60 {
			t.Fatalf("renewal 1.5 s after the storage is back: time to live %d, error %v; want 60", ttl, err)
		}
		// 60 s from the renewal at 92 s
		sleepUntil(t, start, 152*time.Second-time.Millisecond)
		if stored(ctx, t, storage.Backend, id) == nil {
			t.Fatal("the lease renewed after the outage is gone before 152 s")
		}
		sleepUntil(t, start, 152*time.Second+time.Millisecond)
		if stored(ctx, t, storage.Backend, id) != nil {
			t.Error("the lease is still there after 152 s")
		}
	})
}

// A lease nobody renews, and a second outage after the first. An outage
// that is over before the time for a renewal is up gives no time more: the
// lease is ended at 96 s. An outage over that moment does, once: the lease
// could neither be ended nor renewed, and is ended 5 s after the storage
// answers again. A dead lease lives for each outage and 5 s, no longer.
func TestOutagesInRowDoNotKeepDeadLease(t *testing.T) {
	cases := []struct {
		name        string
		down, back  time.Duration
		wantEndedAt time.Duration
		why         string
	}{
		{"second outage before the time for a renewal is up", 92500 * time.Millisecond, 93500 * time.Millisecond, 96 * time.Second, "5 s after the first outage"},
		// asked at 101 s, the first answer after the second outage
		{"second outage over the end of the time for a renewal", 94500 * time.Millisecond, 100500 * time.Millisecond, 106 * time.Second, "5 s after the second outage"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				ctx := t.Context()
				_, storage, start, id := outageOverDeadline(ctx, t)
				sleepUntil(t, start, tc.down)
				storage.down.Store(true)
				sleepUntil(t, start, tc.back)
				storage.down.Store(false)
				sleepUntil(t, start, tc.wantEndedAt-time.Millisecond)
				if stored(ctx, t, storage.Backend, id) == nil {
					t.Fatalf("the lease is gone before %s, %s", tc.wantEndedAt, tc.why)
				}
				sleepUntil(t, start, tc.wantEndedAt+time.Millisecond)
				if stored(ctx, t, storage.Backend, id) != nil {
					t.Errorf("the lease is still there after %s, %s", tc.wantEndedAt, tc.why)
				}
			})
		})
	}
}
