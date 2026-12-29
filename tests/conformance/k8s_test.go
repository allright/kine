package conformance

import (
	"testing"

	"go.etcd.io/etcd/api/v3/mvccpb"
	clientv3 "go.etcd.io/etcd/client/v3"
	"go.etcd.io/etcd/client/v3/kubernetes"
)

// create stores a new key the way kube-apiserver does and returns its
// revision.
func create(t testing.TB, c *clientv3.Client, key, value string) int64 {
	t.Helper()
	resp, err := apiserver(c).OptimisticPut(requestContext(t), key, []byte(value), 0, kubernetes.PutOptions{})
	if err != nil {
		t.Fatalf("create %s: %v", key, err)
	}
	if !resp.Succeeded {
		t.Fatalf("create %s did not succeed", key)
	}
	return resp.Revision
}

// wantStored checks the key a refused transaction returned.
func wantStored(t testing.TB, got *mvccpb.KeyValue, value string, modRevision int64) {
	t.Helper()
	if got == nil {
		t.Fatalf("refused transaction returned no key, want value %q at revision %d", value, modRevision)
	}
	if string(got.Value) != value || got.ModRevision != modRevision {
		t.Errorf("refused transaction returned value %q at revision %d, want %q at %d", got.Value, got.ModRevision, value, modRevision)
	}
}

// The requests here are the ones kube-apiserver sends, built by the same
// client package it uses.

// Create transaction (mod revision is 0, then put, else get): the first one
// succeeds, the second one does not and returns the stored value.
func TestK8sCreate(t *testing.T) {
	conform(t, func(t testing.TB, c *clientv3.Client) {
		const key = "/registry/pods/default/web"
		store := apiserver(c)
		ctx := requestContext(t)

		first, err := store.OptimisticPut(ctx, key, []byte("one"), 0, kubernetes.PutOptions{GetOnFailure: true})
		if err != nil {
			t.Fatalf("first create: %v", err)
		}
		if !first.Succeeded || first.Revision <= 0 {
			t.Fatalf("first create: succeeded %v at revision %d, want success at a revision", first.Succeeded, first.Revision)
		}
		if kv := get(t, c, key); string(kv.Value) != "one" || kv.ModRevision != first.Revision {
			t.Errorf("created key has value %q at revision %d, want %q at %d", kv.Value, kv.ModRevision, "one", first.Revision)
		}

		second, err := store.OptimisticPut(ctx, key, []byte("two"), 0, kubernetes.PutOptions{GetOnFailure: true})
		if err != nil {
			t.Fatalf("second create: %v", err)
		}
		if second.Succeeded {
			t.Fatalf("second create of the same key succeeded")
		}
		wantStored(t, second.KV, "one", first.Revision)
	})
}

// Update by revision: with the current revision it succeeds, with a stale
// one it does not and returns the current value and revision.
func TestK8sUpdate(t *testing.T) {
	conform(t, func(t testing.TB, c *clientv3.Client) {
		const key = "/registry/pods/default/web"
		store := apiserver(c)
		ctx := requestContext(t)
		created := create(t, c, key, "one")

		fresh, err := store.OptimisticPut(ctx, key, []byte("two"), created, kubernetes.PutOptions{GetOnFailure: true})
		if err != nil {
			t.Fatalf("update at the current revision: %v", err)
		}
		if !fresh.Succeeded || fresh.Revision <= created {
			t.Fatalf("update at the current revision %d: succeeded %v at revision %d, want success at a greater one", created, fresh.Succeeded, fresh.Revision)
		}
		if kv := get(t, c, key); string(kv.Value) != "two" || kv.ModRevision != fresh.Revision || kv.CreateRevision != created {
			t.Errorf("updated key has value %q, revision %d, create revision %d, want %q, %d, %d", kv.Value, kv.ModRevision, kv.CreateRevision, "two", fresh.Revision, created)
		}

		stale, err := store.OptimisticPut(ctx, key, []byte("three"), created, kubernetes.PutOptions{GetOnFailure: true})
		if err != nil {
			t.Fatalf("update at a stale revision: %v", err)
		}
		if stale.Succeeded {
			t.Fatalf("update at the stale revision %d succeeded", created)
		}
		wantStored(t, stale.KV, "two", fresh.Revision)
	})
}

// Delete by revision: with a stale revision it does not delete and returns
// the current value, with the current one it deletes the key.
func TestK8sDelete(t *testing.T) {
	conform(t, func(t testing.TB, c *clientv3.Client) {
		const key = "/registry/pods/default/web"
		store := apiserver(c)
		ctx := requestContext(t)
		created := create(t, c, key, "one")
		updated, err := store.OptimisticPut(ctx, key, []byte("two"), created, kubernetes.PutOptions{})
		if err != nil || !updated.Succeeded {
			t.Fatalf("update: succeeded %v, error %v", updated.Succeeded, err)
		}

		stale, err := store.OptimisticDelete(ctx, key, created, kubernetes.DeleteOptions{GetOnFailure: true})
		if err != nil {
			t.Fatalf("delete at a stale revision: %v", err)
		}
		if stale.Succeeded {
			t.Fatalf("delete at the stale revision %d succeeded", created)
		}
		wantStored(t, stale.KV, "two", updated.Revision)

		fresh, err := store.OptimisticDelete(ctx, key, updated.Revision, kubernetes.DeleteOptions{GetOnFailure: true})
		if err != nil {
			t.Fatalf("delete at the current revision: %v", err)
		}
		if !fresh.Succeeded || fresh.Revision <= updated.Revision {
			t.Fatalf("delete at the current revision %d: succeeded %v at revision %d, want success at a greater one", updated.Revision, fresh.Succeeded, fresh.Revision)
		}
		after, err := store.Get(ctx, key, kubernetes.GetOptions{})
		if err != nil {
			t.Fatalf("get after delete: %v", err)
		}
		if after.KV != nil {
			t.Errorf("key still has value %q after its delete", after.KV.Value)
		}
	})
}

// Five keys of a prefix are listed in pages of 2 at the revision of the
// first page, with a sixth key written in between: every page reports More
// and the Count of keys left, the five keys come once each and in order, the
// sixth does not come.
func TestK8sListPaged(t *testing.T) {
	t.Skip("TODO")
}

// A key of a prefix is created, updated and deleted after a list, then the
// prefix is watched from the list revision: the three events come in that
// order, each with the previous value; a key outside the prefix is not seen.
func TestK8sWatchPrefix(t *testing.T) {
	t.Skip("TODO")
}

// A progress request on a watch stream is answered with a progress
// notification whose revision is not less than that of the last write.
func TestK8sWatchProgress(t *testing.T) {
	t.Skip("TODO")
}

// The history is compacted the way kube-apiserver does it, then a list at a
// compacted revision fails with the compaction error.
func TestK8sCompact(t *testing.T) {
	t.Skip("TODO")
}

// A key under a 5 second lease that nobody renews disappears, not earlier
// than the lease allows, and its watcher sees the delete.
func TestK8sEventExpires(t *testing.T) {
	t.Skip("TODO")
}

// A key is rewritten under a new 5 second lease every 2 seconds: in 15
// seconds it never disappears.
func TestK8sMasterLeaseRewrite(t *testing.T) {
	t.Skip("TODO")
}
