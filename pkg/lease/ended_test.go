package lease

import (
	"context"
	"strings"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/k3s-io/kine/pkg/server"
)

// endedAfterRead is a storage where a lease is ended right after a read of
// its record: the read answers with the record, and by the time the caller
// has the answer the record is deleted and the lessor has got the event of
// the delete. Its watch brings no write of a record, so that the lessor
// learns of a lease only by reading.
type endedAfterRead struct {
	server.Backend
	t *testing.T
	// armed is set for the one read that loses the race.
	armed atomic.Bool
	// eventTaken returns when the lessor has taken the event of the delete.
	eventTaken func()
}

func (s *endedAfterRead) Watch(ctx context.Context, revision int64) server.WatchResult {
	result := s.Backend.Watch(ctx, revision)
	seen := make(chan server.EventBatch)
	events := result.Eventc
	go func() {
		defer close(seen)
		for batch := range events {
			kept := batch
			kept.Events = nil
			for _, event := range batch.Events {
				if event.Delete || !strings.HasPrefix(event.KV.Key, recordPrefix) {
					kept.Events = append(kept.Events, event)
				}
			}
			select {
			case seen <- kept:
			case <-ctx.Done():
				return
			}
		}
	}()
	result.Eventc = seen
	return result
}

func (s *endedAfterRead) Get(ctx context.Context, key string, revision int64, keysOnly bool) (int64, *server.KeyValue, error) {
	current, kv, err := s.Backend.Get(ctx, key, revision, keysOnly)
	if strings.HasPrefix(key, recordPrefix) && s.armed.CompareAndSwap(true, false) {
		if _, _, ended, err := s.Backend.Delete(ctx, key, 0); err != nil || !ended {
			s.t.Errorf("ending the lease of %s after the read: ended %v, error %v", key, ended, err)
		}
		// the lessor takes the event of the delete before the read is answered
		s.eventTaken()
	}
	return current, kv, err
}

// A write under a lease asks whether the lease is there. The lessor does
// not know the lease and reads its record; the lease is ended elsewhere
// after the read, and the event of the delete comes before the answer of
// the read is looked at. The lease is not there: the answer says so, and a
// key written under it all the same is deleted at its event and does not
// wait for the time to live of a lease that has ended.
func TestExistsReadRacingWithEndDoesNotBringLeaseBack(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx := t.Context()
		inner := newStorage(t)
		storage := &endedAfterRead{Backend: inner, t: t, eventTaken: synctest.Wait}
		lessor := New(storage)
		go lessor.Run(ctx)
		synctest.Wait()

		id := grant(ctx, t, New(inner), 30)
		synctest.Wait()
		storage.armed.Store(true)
		exists, err := lessor.Exists(ctx, id)
		if err != nil {
			t.Fatalf("Exists: %v", err)
		}
		if exists {
			t.Error("Exists says the lease is there after the event of its end")
		}
		if lessor.knows(id) {
			t.Error("the ended lease is back in the memory of the lessor")
		}

		const key = "/locks/late"
		putUnder(ctx, t, inner, key, id)
		synctest.Wait()
		if kv := keyStored(ctx, t, inner, key); kv != nil {
			t.Errorf("key written under the ended lease is still there after its event: %v", kv)
		}
	})
}

// The lessor does not remember the ended leases for ever: a reconcile keeps
// the ones ended since the reconcile before it, a read made before their end
// may still be answered, and drops the rest. Between two reconciles it remembers no
// more than maxEnded of them.
func TestEndedLeasesAreNotRememberedForEver(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx := t.Context()
		storage := newStorage(t)
		lessor := New(storage)
		go lessor.Run(ctx)
		synctest.Wait()
		start := time.Now()

		for range 3 {
			if err := lessor.Revoke(ctx, grant(ctx, t, lessor, 30)); err != nil {
				t.Fatalf("revoke: %v", err)
			}
		}
		synctest.Wait()
		if remembered := lessor.rememberedEnded(); remembered != 3 {
			t.Fatalf("%d ended leases are remembered before the reconcile, want 3", remembered)
		}
		sleepUntil(t, start, reconcileInterval+time.Millisecond)
		if remembered := lessor.rememberedEnded(); remembered != 3 {
			t.Errorf("%d ended leases are remembered after the first reconcile, want 3", remembered)
		}
		sleepUntil(t, start, 2*reconcileInterval+time.Millisecond)
		if remembered := lessor.rememberedEnded(); remembered != 0 {
			t.Errorf("%d ended leases are remembered after the second reconcile, want 0", remembered)
		}

		for id := range int64(maxEnded + 5) {
			lessor.gone(server.FirstLeaseID+id, 1000+id)
		}
		if remembered := lessor.rememberedEnded(); remembered > maxEnded {
			t.Errorf("%d ended leases are remembered, want at most %d", remembered, maxEnded)
		}
		// the one ended last is the one a late record is most likely of
		last := int64(server.FirstLeaseID + maxEnded + 4)
		if !lessor.endedSince(last, 1000) {
			t.Error("the lease ended last is not remembered at the limit")
		}
	})
}

// rememberedEnded returns how many ended leases the lessor remembers.
func (l *Lessor) rememberedEnded() int {
	l.mu.Lock()
	defer l.mu.Unlock()
	return len(l.ended)
}

// endedAfterRenew is a storage where a lease is ended right after a renewal
// of it: the write of the record goes through, and by the time the caller
// has the answer the record is deleted and the lessor has got the event of
// the delete.
type endedAfterRenew struct {
	server.Backend
	t *testing.T
}

func (s *endedAfterRenew) Update(ctx context.Context, key string, value []byte, revision, lease int64) (int64, *server.KeyValue, bool, error) {
	current, kv, updated, err := s.Backend.Update(ctx, key, value, revision, lease)
	if strings.HasPrefix(key, recordPrefix) && updated {
		if _, _, ended, err := s.Backend.Delete(ctx, key, 0); err != nil || !ended {
			s.t.Errorf("ending the lease of %s after the renewal: ended %v, error %v", key, ended, err)
		}
		synctest.Wait()
	}
	return current, kv, updated, err
}

// A lease is renewed and then revoked elsewhere, and the event of the
// revoke comes before the lessor takes note of its own renewal. The lease
// is not there: the renewal does not bring it back into the memory.
func TestRenewRacingWithEndDoesNotBringLeaseBack(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx := t.Context()
		lessor := New(&endedAfterRenew{Backend: newStorage(t), t: t})
		go lessor.Run(ctx)
		synctest.Wait()

		id := grant(ctx, t, lessor, 30)
		synctest.Wait()
		if _, err := lessor.Renew(ctx, id); err != nil {
			t.Fatalf("renew: %v", err)
		}
		if lessor.knows(id) {
			t.Error("the ended lease is back in the memory of the lessor after its renewal")
		}
		if exists, err := lessor.Exists(ctx, id); err != nil || exists {
			t.Errorf("Exists after the end of the lease = %v, %v, want false", exists, err)
		}
	})
}

// The event of a key under a lease the lessor does not know comes, the
// lessor reads the record of the lease, and the lease is ended elsewhere
// after the read; the event of the delete comes before the answer of the
// read is looked at. The lease has ended: the key seen before the read is
// deleted now, not after a wait, and the lease is not in the memory.
func TestOrphanCheckReadRacingWithEndDeletesKey(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx := t.Context()
		inner := newStorage(t)
		storage := &endedAfterRead{Backend: inner, t: t}
		lessor := New(storage)
		go lessor.Run(ctx)
		synctest.Wait()

		id := grant(ctx, t, New(inner), 30)
		synctest.Wait()
		// the read is made by the lessor itself, while the test waits for it
		storage.eventTaken = func() {
			for !lessor.endedSince(id, 0) {
				time.Sleep(time.Millisecond)
			}
		}
		storage.armed.Store(true)
		const key = "/locks/a"
		putUnder(ctx, t, inner, key, id)
		// the hook of the read looks every millisecond; the look after the
		// grace period would come after 2 s
		time.Sleep(100 * time.Millisecond)
		synctest.Wait()
		if storage.armed.Load() {
			t.Fatal("the lessor has not read the record of the lease of the key")
		}
		if kv := keyStored(ctx, t, inner, key); kv != nil {
			t.Errorf("key of the ended lease is still there: %v", kv)
		}
		if lessor.knows(id) {
			t.Error("the ended lease is in the memory of the lessor")
		}
	})
}
