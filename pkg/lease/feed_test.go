package lease

import (
	"context"
	"testing"
	"testing/synctest"
	"time"

	"go.uber.org/goleak"
)

func TestMain(m *testing.M) {
	goleak.VerifyTestMain(m)
}

// The watch of the storage fails with the compaction error: the lessor
// lists the leases again and goes on ending them.
func TestFeedRestartsAfterCompaction(t *testing.T) {
	t.Skip("TODO: not written yet")
}

// A lease is in the storage and no event of it came: after the reconcile it
// is known to the lessor and ends in its time.
func TestReconcileFindsMissedLease(t *testing.T) {
	t.Skip("TODO: not written yet")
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
			t.Fatalf("Run has not returned a minute after its context was cancelled")
		}
		synctest.Wait()
		if err := goleak.Find(before); err != nil {
			t.Errorf("goroutines left after Run has returned: %v", err)
		}
	})
}
