package lease

import (
	"context"
	"testing"
	"testing/synctest"
	"time"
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
func wantWindowAfter(ctx context.Context, t *testing.T, storage *outage, start time.Time, back time.Duration, id int64) {
	t.Helper()
	sleepUntil(t, start, back+5*time.Second)
	if stored(ctx, t, storage.Backend, id) == nil {
		t.Fatalf("the lease is gone before %s, 5 s after the storage is back", back+5*time.Second)
	}
	sleepUntil(t, start, back+6*time.Second)
	if stored(ctx, t, storage.Backend, id) != nil {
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
		wantWindowAfter(ctx, t, storage, start, back, id)
	})
}
