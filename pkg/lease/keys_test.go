package lease

import (
	"context"
	"fmt"
	"strings"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/google/go-cmp/cmp"
	"github.com/k3s-io/kine/pkg/server"
)

// leaseBlind is a storage whose watch brings no event of the record of a
// lease, the way a lessor misses a record written while it was not looking:
// it sees the keys and learns of the leases only by reading.
type leaseBlind struct {
	server.Backend
}

func (s leaseBlind) Watch(ctx context.Context, revision int64) server.WatchResult {
	result := s.Backend.Watch(ctx, revision)
	seen := make(chan server.EventBatch)
	events := result.Eventc
	go func() {
		defer close(seen)
		for batch := range events {
			kept := batch
			kept.Events = nil
			for _, event := range batch.Events {
				if !strings.HasPrefix(event.KV.Key, recordPrefix) {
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

// putUnder writes a new key under the lease number and returns its revision.
func putUnder(ctx context.Context, t *testing.T, storage server.Backend, key string, lease int64) int64 {
	t.Helper()
	revision, err := storage.Create(ctx, key, []byte("value"), lease)
	if err != nil {
		t.Fatalf("writing %s under the lease %d: %v", key, lease, err)
	}
	return revision
}

// keyStored returns the key as it is in the storage, nil when it is not there.
func keyStored(ctx context.Context, t *testing.T, storage server.Backend, key string) *server.KeyValue {
	t.Helper()
	_, kv, err := storage.Get(ctx, key, 0, false)
	if err != nil {
		t.Fatalf("reading %s: %v", key, err)
	}
	return kv
}

// A lease is in the storage, the lessor got no event of it, and the event of
// a key under it comes. The lessor does not take its own memory for the
// truth: it reads the record of the lease, leaves the key, and counts the
// time to live of the lease from now, with the grace period of a lease
// another kine has granted.
func TestKeyUnderLeaseUnknownToMemoryIsKept(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx := t.Context()
		inner := newStorage(t)
		lessor := New(leaseBlind{inner})
		lessor.jitter = 0
		go lessor.Run(ctx)
		synctest.Wait()
		start := time.Now()

		id := grant(ctx, t, New(inner), 10)
		const key = "/locks/a"
		written := putUnder(ctx, t, inner, key, id)
		synctest.Wait()
		if kv := keyStored(ctx, t, inner, key); kv == nil || kv.ModRevision != written {
			t.Fatalf("key under a live lease is %v after its event, want it as written at the revision %d", kv, written)
		}

		// 10 s and the grace period of 2 s from the event of the key
		sleepUntil(t, start, 12*time.Second-time.Millisecond)
		if stored(ctx, t, inner, id) == nil {
			t.Fatal("the lease is gone before 12 s")
		}
		if keyStored(ctx, t, inner, key) == nil {
			t.Fatal("the key is gone while its lease is there")
		}
		sleepUntil(t, start, 12*time.Second+time.Millisecond)
		if stored(ctx, t, inner, id) != nil {
			t.Error("the lease is still there after 12 s: the lessor has not taken it at the event of its key")
		}
	})
}

// The event of a key written under a lease comes after the lease has ended:
// the lessor reads the record, finds none and deletes the key.
func TestKeyPutAfterLeaseDeathIsRemoved(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx := t.Context()
		storage := newStorage(t)
		lessor := New(storage)
		go lessor.Run(ctx)
		synctest.Wait()

		id := grant(ctx, t, lessor, 10)
		if err := lessor.Revoke(ctx, id); err != nil {
			t.Fatalf("revoke: %v", err)
		}
		synctest.Wait()
		const key = "/locks/late"
		putUnder(ctx, t, storage, key, id)
		synctest.Wait()
		if kv := keyStored(ctx, t, storage, key); kv != nil {
			t.Errorf("key written under an ended lease is still there: %v", kv)
		}
	})
}

// rewrittenBeforeDelete is a storage where a key is written again, under no
// lease, just before the lessor reads the record of a lease: after the
// lessor has seen the key under the lease, before it deletes the key.
type rewrittenBeforeDelete struct {
	server.Backend
	t   *testing.T
	key string
}

func (s *rewrittenBeforeDelete) Get(ctx context.Context, key string, revision int64, keysOnly bool) (int64, *server.KeyValue, error) {
	if strings.HasPrefix(key, recordPrefix) && s.key != "" {
		rewritten := s.key
		s.key = ""
		_, kv, err := s.Backend.Get(ctx, rewritten, 0, false)
		if err != nil || kv == nil {
			s.t.Errorf("reading %s to write it again: %v, %v", rewritten, kv, err)
		} else if _, _, updated, err := s.Backend.Update(ctx, rewritten, []byte("kept"), kv.ModRevision, 0); err != nil || !updated {
			s.t.Errorf("writing %s again: updated %v, error %v", rewritten, updated, err)
		}
	}
	return s.Backend.Get(ctx, key, revision, keysOnly)
}

// A key seen under an ended lease is written again, under no lease, before
// the lessor gets to delete it. The delete asks for the revision the key
// had under the lease: it does not go through and the key stays, also after
// the next reconcile.
func TestDeleteIsConditionalOnRevision(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx := t.Context()
		inner := newStorage(t)
		const key = "/locks/moved"
		storage := &rewrittenBeforeDelete{Backend: inner, t: t}
		lessor := New(storage)
		go lessor.Run(ctx)
		synctest.Wait()

		// a number no lease has: the key is an orphan when its event comes
		storage.key = key
		putUnder(ctx, t, inner, key, server.FirstLeaseID+7)
		synctest.Wait()
		time.Sleep(reconcileInterval + time.Second)
		synctest.Wait()

		kv := keyStored(ctx, t, inner, key)
		if kv == nil {
			t.Fatal("key written again under no lease was deleted for the lease it was under before")
		}
		if string(kv.Value) != "kept" || kv.Lease != 0 {
			t.Errorf("key is %q under the lease %d, want %q under no lease", kv.Value, kv.Lease, "kept")
		}
	})
}

// unreadable is a storage that for a while fails to read the records of
// the leases.
type unreadable struct {
	server.Backend
	failing atomic.Bool
}

func (s *unreadable) Get(ctx context.Context, key string, revision int64, keysOnly bool) (int64, *server.KeyValue, error) {
	if s.failing.Load() && strings.HasPrefix(key, recordPrefix) {
		return 0, nil, errDown
	}
	return s.Backend.Get(ctx, key, revision, keysOnly)
}

// The lessor cannot read the record of the lease of a key it does not know
// the lease of: it does not delete the key, the lease may be alive. It asks
// again every second, and deletes the key when the storage answers that
// there is no record.
func TestOrphanCheckReadFailureKeepsKey(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx := t.Context()
		inner := newStorage(t)
		storage := &unreadable{Backend: inner}
		lessor := New(storage)
		go lessor.Run(ctx)
		synctest.Wait()
		start := time.Now()

		const key = "/locks/unsure"
		storage.failing.Store(true)
		written := putUnder(ctx, t, inner, key, server.FirstLeaseID+7)
		sleepUntil(t, start, 30*time.Second+500*time.Millisecond)
		if kv := keyStored(ctx, t, inner, key); kv == nil || kv.ModRevision != written {
			t.Fatalf("key is %v while its lease cannot be read, want it as written at the revision %d", kv, written)
		}
		storage.failing.Store(false)
		// asked every second since the write
		sleepUntil(t, start, 31*time.Second+time.Millisecond)
		if kv := keyStored(ctx, t, inner, key); kv != nil {
			t.Errorf("key of no lease is still there a second after its lease could be read: %v", kv)
		}
	})
}

// A key is in the storage under the number of a lease that is not there
// when the lessor starts: the lessor deletes it. A key under a lease that
// is there, and a key under no lease, stay.
func TestOrphansRemovedAtStart(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx := t.Context()
		storage := newStorage(t)
		live := grant(ctx, t, New(storage), 10)
		const orphan, held, free = "/locks/orphan", "/locks/held", "/config/free"
		putUnder(ctx, t, storage, orphan, server.FirstLeaseID+7)
		putUnder(ctx, t, storage, held, live)
		putUnder(ctx, t, storage, free, 0)

		go New(storage).Run(ctx)
		synctest.Wait()
		if kv := keyStored(ctx, t, storage, orphan); kv != nil {
			t.Errorf("key of no lease is still there after the start: %v", kv)
		}
		if keyStored(ctx, t, storage, held) == nil {
			t.Error("key of a live lease is gone after the start")
		}
		if keyStored(ctx, t, storage, free) == nil {
			t.Error("key under no lease is gone after the start")
		}
	})
}

// grantedBetweenReads is a storage where a lease is granted and a key is
// written under it after the first of the two reads of a starting lessor
// was answered and before the second one is.
type grantedBetweenReads struct {
	server.Backend
	t     *testing.T
	key   string
	reads int
}

func (s *grantedBetweenReads) List(ctx context.Context, key, end string, limit, revision int64, keysOnly bool) (int64, []*server.KeyValue, error) {
	// a read begins with a list at no revision
	if revision == 0 {
		s.reads++
		if s.reads == 2 {
			putUnder(ctx, s.t, s.Backend, s.key, grant(ctx, s.t, New(s.Backend), 10))
		}
	}
	return s.Backend.List(ctx, key, end, limit, revision, keysOnly)
}

// A lease is granted and a key is written under it between the two reads of
// a starting lessor, of the keys and of the leases: the key stays, the
// lessor has not taken it for a key of no lease.
func TestStartOrphanScanRacesWithGrant(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx := t.Context()
		inner := newStorage(t)
		const key = "/locks/fresh"
		storage := &grantedBetweenReads{Backend: inner, t: t, key: key}
		go New(storage).Run(ctx)
		synctest.Wait()
		if storage.reads < 2 {
			t.Fatalf("the lessor has started with %d reads, want the keys and the leases", storage.reads)
		}
		if keyStored(ctx, t, inner, key) == nil {
			t.Error("key written under a lease granted during the start of the lessor is gone")
		}
	})
}

// A lease number below 1<<30 is the time to live of its key, counted by the
// key expiry of kine, and no lease: the lessor leaves such keys alone, the
// one it finds at its start and the one written later, though there is no
// record of a lease with that number.
func TestLegacyLeaseKeysUntouched(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx := t.Context()
		storage := newStorage(t)
		const old, late = "/registry/events/old", "/registry/events/late"
		const seconds = 5000
		putUnder(ctx, t, storage, old, seconds)
		go New(storage).Run(ctx)
		synctest.Wait()
		putUnder(ctx, t, storage, late, seconds)
		time.Sleep(reconcileInterval + time.Second)
		synctest.Wait()
		for _, key := range []string{old, late} {
			if keyStored(ctx, t, storage, key) == nil {
				t.Errorf("%s, a key with a time to live of %d s, is gone after %s", key, seconds, reconcileInterval+time.Second)
			}
		}
	})
}

// wantKeys checks which of the keys are in the storage.
func wantKeys(ctx context.Context, t *testing.T, storage server.Backend, there bool, when string, keys ...string) {
	t.Helper()
	for _, key := range keys {
		if got := keyStored(ctx, t, storage, key) != nil; got != there {
			t.Errorf("%s: key %s is there: %v, want %v", when, key, got, there)
		}
	}
}

// The keys of a lease that is not renewed are there for its whole time to
// live, and are deleted right after the lessor has ended the lease.
func TestKeysGoWhenLeaseEndsHere(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx := t.Context()
		storage := newStorage(t)
		lessor := New(storage)
		go lessor.Run(ctx)
		synctest.Wait()
		start := time.Now()

		id := grant(ctx, t, lessor, 10)
		const first, second = "/locks/a", "/locks/b"
		putUnder(ctx, t, storage, first, id)
		putUnder(ctx, t, storage, second, id)
		sleepUntil(t, start, 10*time.Second-time.Millisecond)
		wantKeys(ctx, t, storage, true, "before the end of the lease", first, second)
		sleepUntil(t, start, 10*time.Second+time.Millisecond)
		if stored(ctx, t, storage, id) != nil {
			t.Fatal("the lease is still there after 10 s")
		}
		wantKeys(ctx, t, storage, false, "right after the end of the lease", first, second)
	})
}

// lostAnswer is a storage that deletes the record of a lease once and
// answers with an error: the answer was lost on its way.
type lostAnswer struct {
	server.Backend
	lost bool
}

func (s *lostAnswer) Delete(ctx context.Context, key string, revision int64) (int64, *server.KeyValue, bool, error) {
	current, record, deleted, err := s.Backend.Delete(ctx, key, revision)
	if deleted && !s.lost && strings.HasPrefix(key, recordPrefix) {
		s.lost = true
		return 0, nil, false, errDown
	}
	return current, record, deleted, err
}

// The lessor has ended a lease and has lost the answer of the storage, and
// the event of it too. At the next try there is no record: the lease was
// ended, by this very delete, and its keys are deleted then.
func TestKeysGoAfterLostAnswerOfOwnDelete(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx := t.Context()
		inner := newStorage(t)
		lessor := New(leaseBlind{&lostAnswer{Backend: inner}})
		go lessor.Run(ctx)
		synctest.Wait()
		start := time.Now()

		id := grant(ctx, t, lessor, 10)
		const key = "/locks/a"
		putUnder(ctx, t, inner, key, id)
		sleepUntil(t, start, 10*time.Second+time.Millisecond)
		if stored(ctx, t, inner, id) != nil {
			t.Fatal("the lease is still there after 10 s: the storage has not done the delete")
		}
		wantKeys(ctx, t, inner, true, "after the lost answer", key)
		// the next try comes a second after the error
		sleepUntil(t, start, 11*time.Second+time.Millisecond)
		wantKeys(ctx, t, inner, false, "after the try that found no record", key)
	})
}

// endElsewhere deletes the record of the lease the way another kine does
// when it ends the lease, and then stops before it deletes the keys.
func endElsewhere(ctx context.Context, t *testing.T, storage server.Backend, id int64) {
	t.Helper()
	if _, _, ended, err := storage.Delete(ctx, recordKey(id), 0); err != nil || !ended {
		t.Fatalf("ending the lease %d: ended %v, error %v", id, ended, err)
	}
}

// Another kine has ended a lease and has not deleted its keys. The lessor
// gives it the grace period of 2 seconds to do so, and deletes the keys
// then itself.
func TestKeysGoWhenLeaseEndedElsewhere(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx := t.Context()
		storage := newStorage(t)
		lessor := New(storage)
		lessor.jitter = 0
		go lessor.Run(ctx)
		synctest.Wait()
		start := time.Now()

		id := grant(ctx, t, lessor, 30)
		const first, second = "/locks/a", "/locks/b"
		putUnder(ctx, t, storage, first, id)
		putUnder(ctx, t, storage, second, id)
		sleepUntil(t, start, 3*time.Second)
		endElsewhere(ctx, t, storage, id)
		sleepUntil(t, start, 5*time.Second-time.Millisecond)
		wantKeys(ctx, t, storage, true, "in the grace period", first, second)
		sleepUntil(t, start, 5*time.Second+time.Millisecond)
		wantKeys(ctx, t, storage, false, "after the grace period", first, second)
	})
}

// Another kine has ended a lease and has not deleted its keys, and the
// lessor got no event of it. The reconcile drops the lease, and its keys
// are deleted then.
func TestKeysGoWhenReconcileDropsLease(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx := t.Context()
		inner := newStorage(t)
		lessor := New(leaseBlind{inner})
		go lessor.Run(ctx)
		synctest.Wait()
		start := time.Now()

		id := grant(ctx, t, lessor, 300)
		const first, second = "/locks/a", "/locks/b"
		putUnder(ctx, t, inner, first, id)
		putUnder(ctx, t, inner, second, id)
		sleepUntil(t, start, 3*time.Second)
		endElsewhere(ctx, t, inner, id)
		sleepUntil(t, start, reconcileInterval-time.Millisecond)
		wantKeys(ctx, t, inner, true, "before the reconcile", first, second)
		sleepUntil(t, start, reconcileInterval+time.Millisecond)
		wantKeys(ctx, t, inner, false, "after the reconcile", first, second)
	})
}

// deleteLog is a storage that writes down the keys it is asked to delete.
type deleteLog struct {
	server.Backend
	deleted []string
}

func (s *deleteLog) Delete(ctx context.Context, key string, revision int64) (int64, *server.KeyValue, bool, error) {
	s.deleted = append(s.deleted, key)
	return s.Backend.Delete(ctx, key, revision)
}

// A revoke deletes the keys of the lease first and its record last: who
// sees the lease gone does not find a key of it any more. The keys of
// another lease stay.
func TestRevokeDeletesKeysThenRecord(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx := t.Context()
		storage := &deleteLog{Backend: newStorage(t)}
		lessor := New(storage)
		go lessor.Run(ctx)
		synctest.Wait()

		id, other := grant(ctx, t, lessor, 30), grant(ctx, t, lessor, 30)
		const first, second, foreign = "/locks/a", "/locks/b", "/locks/other"
		putUnder(ctx, t, storage, second, id)
		putUnder(ctx, t, storage, first, id)
		putUnder(ctx, t, storage, foreign, other)
		synctest.Wait()
		if err := lessor.Revoke(ctx, id); err != nil {
			t.Fatalf("revoke: %v", err)
		}

		want := []string{first, second, recordKey(id)}
		if diff := cmp.Diff(want, storage.deleted); diff != "" {
			t.Errorf("deletes of the revoke (-want +got):\n%s", diff)
		}
		wantKeys(ctx, t, storage, false, "after the revoke", first, second, recordKey(id))
		wantKeys(ctx, t, storage, true, "after the revoke of another lease", foreign, recordKey(other))
	})
}

// keyDeleteFailsOnce is a storage that fails the first delete of a key that
// is not the record of a lease.
type keyDeleteFailsOnce struct {
	server.Backend
	failed bool
}

func (s *keyDeleteFailsOnce) Delete(ctx context.Context, key string, revision int64) (int64, *server.KeyValue, bool, error) {
	if !s.failed && !strings.HasPrefix(key, recordPrefix) {
		s.failed = true
		return 0, nil, false, errDown
	}
	return s.Backend.Delete(ctx, key, revision)
}

// The delete of a key fails in the middle of a revoke. The revoke goes on
// and ends the lease, and then deletes the keys that are left: none of them
// waits for the reconcile.
func TestRevokeDeletesKeysLeftAfterRecord(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx := t.Context()
		storage := &keyDeleteFailsOnce{Backend: newStorage(t)}
		lessor := New(storage)
		go lessor.Run(ctx)
		synctest.Wait()

		id := grant(ctx, t, lessor, 30)
		const first, second = "/locks/a", "/locks/b"
		putUnder(ctx, t, storage, first, id)
		putUnder(ctx, t, storage, second, id)
		synctest.Wait()
		if err := lessor.Revoke(ctx, id); err != nil {
			t.Fatalf("revoke: %v", err)
		}
		wantKeys(ctx, t, storage, false, "after the revoke", first, second, recordKey(id))
	})
}

// keyDeleteRefusedOnce is a storage that refuses the first delete of a key
// that is not the record of a lease, though the key is at the revision
// asked for; it answers with the key as it is.
type keyDeleteRefusedOnce struct {
	server.Backend
	refused bool
}

func (s *keyDeleteRefusedOnce) Delete(ctx context.Context, key string, revision int64) (int64, *server.KeyValue, bool, error) {
	if s.refused || strings.HasPrefix(key, recordPrefix) {
		return s.Backend.Delete(ctx, key, revision)
	}
	s.refused = true
	current, kv, err := s.Backend.Get(ctx, key, 0, false)
	return current, kv, false, err
}

// The storage refuses to delete a key of an ended lease and answers with
// the key at the very revision asked for: nobody has written it again. The
// lessor says so in the log and does not take the key for one that has left
// the lease: it deletes the key when it looks at what is left of the lease,
// after the grace period of 2 seconds.
func TestRefusedKeyDeleteIsRetried(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx := t.Context()
		warnings := warningLog(t)
		inner := newStorage(t)
		lessor := New(&keyDeleteRefusedOnce{Backend: inner})
		lessor.jitter = 0
		go lessor.Run(ctx)
		synctest.Wait()
		start := time.Now()

		id := grant(ctx, t, lessor, 10)
		const key = "/locks/a"
		written := putUnder(ctx, t, inner, key, id)
		sleepUntil(t, start, 12*time.Second-time.Millisecond)
		wantKeys(ctx, t, inner, false, "after the end of the lease", recordKey(id))
		wantKeys(ctx, t, inner, true, "after the refused delete", key)
		want := []string{fmt.Sprintf("Key %s of an ended lease was not deleted though it is at the revision %d the delete asked for, it is tried again", key, written)}
		if diff := cmp.Diff(want, warnings()); diff != "" {
			t.Errorf("warnings after the refused delete (-want +got):\n%s", diff)
		}
		sleepUntil(t, start, 12*time.Second+time.Millisecond)
		wantKeys(ctx, t, inner, false, "after the grace period", key)
	})
}

// The lessor ends a lease of its own, and the delete of one of its keys
// fails. The key is not left for ever: the lessor looks at what is left of
// the lease after the grace period, and deletes the key then.
func TestKeyDeleteFailedAtEndOfLeaseIsRetried(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx := t.Context()
		storage := &keyDeleteFailsOnce{Backend: newStorage(t)}
		lessor := New(storage)
		lessor.jitter = 0
		go lessor.Run(ctx)
		synctest.Wait()
		start := time.Now()

		id := grant(ctx, t, lessor, 10)
		const first, second = "/locks/a", "/locks/b"
		putUnder(ctx, t, storage, first, id)
		putUnder(ctx, t, storage, second, id)
		sleepUntil(t, start, 10*time.Second+time.Millisecond)
		wantKeys(ctx, t, storage, false, "right after the end of the lease", recordKey(id), second)
		wantKeys(ctx, t, storage, true, "right after its delete has failed", first)
		sleepUntil(t, start, 10*time.Second+minGrace-time.Millisecond)
		wantKeys(ctx, t, storage, true, "before the grace period is over", first)
		sleepUntil(t, start, 10*time.Second+minGrace+time.Millisecond)
		wantKeys(ctx, t, storage, false, "after the grace period", first)
	})
}
