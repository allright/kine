package conformance

import (
	"context"
	"testing"

	"go.etcd.io/etcd/api/v3/mvccpb"
	clientv3 "go.etcd.io/etcd/client/v3"
	"go.etcd.io/etcd/client/v3/kubernetes"
)

// requestContext returns a context for requests that have to be answered
// right away.
func requestContext(t testing.TB) context.Context {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), requestTimeout)
	t.Cleanup(cancel)
	return ctx
}

// apiserver returns the client kube-apiserver talks to its storage with.
func apiserver(c *clientv3.Client) kubernetes.Interface {
	return kubernetes.Client{Client: c}
}

// put writes the key and returns the revision of the write.
func put(t testing.TB, c *clientv3.Client, key, value string) int64 {
	t.Helper()
	resp, err := c.Put(requestContext(t), key, value)
	if err != nil {
		t.Fatalf("put %s: %v", key, err)
	}
	return resp.Header.Revision
}

// get returns the key, which has to exist.
func get(t testing.TB, c *clientv3.Client, key string) *mvccpb.KeyValue {
	t.Helper()
	resp, err := c.Get(requestContext(t), key)
	if err != nil {
		t.Fatalf("get %s: %v", key, err)
	}
	if len(resp.Kvs) != 1 {
		t.Fatalf("get %s: %d keys, want 1", key, len(resp.Kvs))
	}
	return resp.Kvs[0]
}

// remove deletes the key the way kube-apiserver does, by its mod revision,
// and returns the revision of the delete.
func remove(t testing.TB, c *clientv3.Client, key string) int64 {
	t.Helper()
	modRevision := get(t, c, key).ModRevision
	resp, err := apiserver(c).OptimisticDelete(requestContext(t), key, modRevision, kubernetes.DeleteOptions{})
	if err != nil {
		t.Fatalf("delete %s: %v", key, err)
	}
	if !resp.Succeeded {
		t.Fatalf("delete %s at revision %d did not succeed", key, modRevision)
	}
	return resp.Revision
}
