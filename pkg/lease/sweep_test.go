package lease

import (
	"context"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/k3s-io/kine/pkg/server"
)

// slowKeyDelete is a storage where the delete of a key that is not the
// record of a lease takes 5 seconds.
type slowKeyDelete struct {
	server.Backend
}

const keyDeleteTime = 5 * time.Second

func (s slowKeyDelete) Delete(ctx context.Context, key string, revision int64) (int64, *server.KeyValue, bool, error) {
	if !strings.HasPrefix(key, recordPrefix) {
		select {
		case <-time.After(keyDeleteTime):
		case <-ctx.Done():
			return 0, nil, false, ctx.Err()
		}
	}
	return s.Backend.Delete(ctx, key, revision)
}

// Two leases with a key each end at one moment, a third two seconds later,
// and the delete of a key takes 5 seconds. The records of all leases whose
// time is up are ended first, and the third in its time: no lease waits
// for the keys of another. The keys go after, one by one.
func TestLeasesEndBeforeKeysOfOthersAreDeleted(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx := t.Context()
		inner := newStorage(t)
		lessor := New(slowKeyDelete{inner})
		go lessor.Run(ctx)
		synctest.Wait()
		start := time.Now()

		first, second, third := grant(ctx, t, lessor, 10), grant(ctx, t, lessor, 10), grant(ctx, t, lessor, 12)
		const firstKey, secondKey = "/locks/a", "/locks/b"
		putUnder(ctx, t, inner, firstKey, first)
		putUnder(ctx, t, inner, secondKey, second)

		sleepUntil(t, start, 10*time.Second+time.Millisecond)
		wantKeys(ctx, t, inner, false, "when the time of both leases is up", recordKey(first), recordKey(second))
		sleepUntil(t, start, 12*time.Second+time.Millisecond)
		wantKeys(ctx, t, inner, false, "when the time of the third lease is up, while keys are deleted", recordKey(third))
		wantKeys(ctx, t, inner, true, "before the two deletes of 5 s are done", secondKey)
		sleepUntil(t, start, 10*time.Second+2*keyDeleteTime+time.Millisecond)
		wantKeys(ctx, t, inner, false, "after the two deletes of 5 s", firstKey, secondKey)
	})
}

// The event of a key under a lease that has ended comes, and the delete of
// the key takes 5 seconds. The events go on meanwhile: a lease granted
// elsewhere right after is known to the lessor at once, and a write under
// it costs no read of the storage.
func TestEventsGoOnWhileKeysAreDeleted(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx := t.Context()
		inner := newStorage(t)
		lessor := New(slowKeyDelete{inner})
		go lessor.Run(ctx)
		synctest.Wait()
		start := time.Now()

		const key = "/locks/late"
		putUnder(ctx, t, inner, key, server.FirstLeaseID+7)
		synctest.Wait()
		id := grant(ctx, t, New(inner), 30)
		synctest.Wait()
		if !lessor.knows(id) {
			t.Error("the lessor has not got the event of a grant while a key is deleted")
		}
		wantKeys(ctx, t, inner, true, "before the delete of 5 s is done", key)
		sleepUntil(t, start, keyDeleteTime+time.Millisecond)
		wantKeys(ctx, t, inner, false, "after the delete of 5 s", key)
	})
}

// Another kine has ended a lease and left its keys, and the storage is
// down when this lessor looks at them after the grace period. The question
// about the lease is not dropped until the reconcile, up to a minute
// later: it is asked again every second, and the keys are deleted with the
// first answer.
func TestUnconfirmedKeysAreAskedAboutAgainAfterOutage(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx := t.Context()
		inner := newStorage(t)
		storage := &outage{Backend: inner}
		lessor := New(storage)
		lessor.jitter = 0
		go lessor.Run(ctx)
		synctest.Wait()
		start := time.Now()

		id := grant(ctx, t, lessor, 300)
		keys := []string{"/locks/a", "/locks/b"}
		for _, key := range keys {
			putUnder(ctx, t, inner, key, id)
		}
		sleepUntil(t, start, 4*time.Second)
		endElsewhere(ctx, t, inner, id)
		// down over the look at the keys at 6 s, after the grace period
		sleepUntil(t, start, 5*time.Second)
		storage.down.Store(true)
		sleepUntil(t, start, 8*time.Second+500*time.Millisecond)
		wantKeys(ctx, t, inner, true, "while the storage is down", keys...)
		storage.down.Store(false)
		// asked at 6 s, 7 s and 8 s without an answer, and at 9 s
		sleepUntil(t, start, 9*time.Second+time.Millisecond)
		wantKeys(ctx, t, inner, false, "a second after the storage is back", keys...)
	})
}
