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
// deletes it is asked for meanwhile.
type countedOutage struct {
	*outage
	deletes atomic.Int64
}

func (s *countedOutage) Delete(ctx context.Context, key string, revision int64) (int64, *server.KeyValue, bool, error) {
	if s.down.Load() {
		s.deletes.Add(1)
	}
	return s.outage.Delete(ctx, key, revision)
}

// The storage is down for a minute, over the time of three leases, over the
// look at the three keys of a lease ended elsewhere, and over a reconcile.
// The log has one warning for the whole outage and one line when it is
// over, not a line for every lease and key at every try. The lessor asks
// the storage once a second, not once for every lease: after two deletes of
// keys failed in a row it leaves the third, and one failed end of a lease
// puts off the other two. All of it is done within a second after the
// storage is back.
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
		// the keys at 6 s: 2 deletes; the leases from 10 s to 64 s: 55 tries
		if deletes := storage.deletes.Load(); deletes != 57 {
			t.Errorf("%d deletes were asked of the storage while it was down, want 57", deletes)
		}
		const back = "The storage answers the lessor again after 59s"
		want := []string{"The storage has failed a request of the lessor: leases are not ended and their keys are not deleted until it answers, it is asked again every 1s: storage is down"}
		if diff := cmp.Diff(want, lines()); diff != "" {
			t.Errorf("log of the outage (-want +got):\n%s", diff)
		}

		storage.down.Store(false)
		sleepUntil(t, start, 65*time.Second+time.Millisecond)
		for _, id := range leases {
			wantKeys(ctx, t, inner, false, "a second after the storage is back", recordKey(id))
		}
		wantKeys(ctx, t, inner, false, "a second after the storage is back", keys...)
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
