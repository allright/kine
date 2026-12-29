package lease

import (
	"fmt"
	"testing"
	"testing/synctest"
	"time"

	"github.com/google/go-cmp/cmp"
)

// What kube-apiserver does with leases, against the lessor and its storage.

// leaseRecords returns the numbers of the leases that have a record in the
// storage.
func leaseRecords(t *testing.T, lessor *Lessor) []int64 {
	t.Helper()
	_, records, err := lessor.list(t.Context())
	if err != nil {
		t.Fatalf("listing the records of the leases: %v", err)
	}
	ids := []int64{}
	for _, record := range records {
		id, ok := recordID(record.Key)
		if !ok {
			t.Fatalf("the record %s is not of a lease", record.Key)
		}
		ids = append(ids, id)
	}
	return ids
}

// The key of a master of kube-apiserver is written again every 2 seconds,
// each time under a new lease of 3 seconds. In 20 seconds it is never gone
// and never anything but the last write, and the leases of the earlier
// writes end one by one: only the last one is left. Once the writes stop,
// the key lives the 3 seconds of its last lease and goes with it.
func TestMasterLeasePattern(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const (
			key          = "/registry/masterleases/10.0.0.1"
			ttl          = 3
			rewriteEvery = 2 * time.Second
			rewrites     = 10 // at 0, 2, … 18 seconds
			lookEvery    = 100 * time.Millisecond
		)
		ctx := t.Context()
		storage := newStorage(t)
		lessor := New(storage)
		go lessor.Run(ctx)
		synctest.Wait()
		start := time.Now()

		var last, revision int64
		for write := range rewrites {
			last = grant(ctx, t, lessor, ttl)
			if write == 0 {
				revision = putUnder(ctx, t, storage, key, last)
			} else {
				updated, _, ok, err := storage.Update(ctx, key, []byte("value"), revision, last)
				if err != nil || !ok {
					t.Fatalf("rewrite %d under the lease %d: done %v, error %v", write, last, ok, err)
				}
				revision = updated
			}
			written := time.Duration(write) * rewriteEvery
			for looked := lookEvery; looked <= rewriteEvery; looked += lookEvery {
				sleepUntil(t, start, written+looked)
				if kv := keyStored(ctx, t, storage, key); kv == nil || kv.ModRevision != revision || kv.Lease != last {
					t.Fatalf("%s after the start the key is %+v, want it as written at the revision %d under the lease %d", time.Since(start), kv, revision, last)
				}
			}
		}
		if diff := cmp.Diff([]int64{last}, leaseRecords(t, lessor)); diff != "" {
			t.Errorf("leases left after 20 seconds, want only the last one (-want +got):\n%s", diff)
		}

		lastWrite := time.Duration(rewrites-1) * rewriteEvery
		sleepUntil(t, start, lastWrite+ttl*time.Second-time.Millisecond)
		wantKeys(ctx, t, storage, true, "before the end of the last lease", key)
		sleepUntil(t, start, lastWrite+ttl*time.Second+time.Millisecond)
		wantKeys(ctx, t, storage, false, "right after the end of the last lease", key)
		if diff := cmp.Diff([]int64{}, leaseRecords(t, lessor)); diff != "" {
			t.Errorf("leases left after the last one has ended (-want +got):\n%s", diff)
		}
	})
}

// A hundred events of Kubernetes are written under one lease of 60 seconds
// that nobody renews, the last of them 30 seconds after the grant. All of
// them are there until the lease ends, whenever they were written, and all
// are gone right after it.
func TestEventPattern(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const (
			ttl      = 60
			events   = 100
			lateFrom = 50 // these are written 30 seconds after the grant
		)
		ctx := t.Context()
		storage := newStorage(t)
		lessor := New(storage)
		go lessor.Run(ctx)
		synctest.Wait()
		start := time.Now()

		id := grant(ctx, t, lessor, ttl)
		keys := make([]string, events)
		for i := range keys {
			keys[i] = fmt.Sprintf("/registry/events/default/pod.%03d", i)
			if i == lateFrom {
				sleepUntil(t, start, 30*time.Second)
				wantKeys(ctx, t, storage, true, "30 seconds after the grant", keys[:i]...)
			}
			putUnder(ctx, t, storage, keys[i], id)
		}

		sleepUntil(t, start, ttl*time.Second-time.Millisecond)
		wantKeys(ctx, t, storage, true, "before the end of the lease", keys...)
		sleepUntil(t, start, ttl*time.Second+time.Millisecond)
		wantKeys(ctx, t, storage, false, "right after the end of the lease", keys...)
		if diff := cmp.Diff([]int64{}, leaseRecords(t, lessor)); diff != "" {
			t.Errorf("leases left (-want +got):\n%s", diff)
		}
	})
}
