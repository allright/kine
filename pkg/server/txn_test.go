package server_test

import (
	"context"
	"errors"
	"sync"
	"testing"

	"github.com/k3s-io/kine/pkg/drivers"
	"github.com/k3s-io/kine/pkg/drivers/memory"
	"github.com/k3s-io/kine/pkg/server"
	"go.etcd.io/etcd/api/v3/etcdserverpb"
)

const (
	lockPrefix = "/lock/"
	lockKey    = "/lock/1f"
	// sessionLease is the lease of the session that sends the transactions.
	sessionLease = server.FirstLeaseID + 0x1f
)

func createdAt(key string, revision int64) []*etcdserverpb.Compare {
	return []*etcdserverpb.Compare{{
		Key: []byte(key), Target: etcdserverpb.Compare_CREATE, Result: etcdserverpb.Compare_EQUAL,
		TargetUnion: &etcdserverpb.Compare_CreateRevision{CreateRevision: revision},
	}}
}

func putOp(key string, lease int64) *etcdserverpb.RequestOp {
	return &etcdserverpb.RequestOp{Request: &etcdserverpb.RequestOp_RequestPut{
		RequestPut: &etcdserverpb.PutRequest{Key: []byte(key), Value: []byte("v"), Lease: lease},
	}}
}

func getOp(key string) *etcdserverpb.RequestOp {
	return &etcdserverpb.RequestOp{Request: &etcdserverpb.RequestOp_RequestRange{
		RequestRange: &etcdserverpb.RangeRequest{Key: []byte(key)},
	}}
}

// oldestOp reads the oldest key of the queue, as the mutex does.
func oldestOp(prefix string) *etcdserverpb.RequestOp {
	return &etcdserverpb.RequestOp{Request: &etcdserverpb.RequestOp_RequestRange{RequestRange: oldestRange(prefix)}}
}

func oldestRange(prefix string) *etcdserverpb.RangeRequest {
	return &etcdserverpb.RangeRequest{
		Key: []byte(prefix), RangeEnd: []byte(prefix[:len(prefix)-1] + "0"), Limit: 1,
		SortTarget: etcdserverpb.RangeRequest_CREATE, SortOrder: etcdserverpb.RangeRequest_ASCEND,
	}
}

// acquireTxn is the transaction a mutex takes its place in the queue with.
func acquireTxn(key string, lease int64) *etcdserverpb.TxnRequest {
	return &etcdserverpb.TxnRequest{
		Compare: createdAt(key, 0),
		Success: []*etcdserverpb.RequestOp{putOp(key, lease), oldestOp(lockPrefix)},
		Failure: []*etcdserverpb.RequestOp{getOp(key), oldestOp(lockPrefix)},
	}
}

// proclaimTxn is the transaction a leader rewrites its key with.
func proclaimTxn(key string, created, lease int64) *etcdserverpb.TxnRequest {
	return &etcdserverpb.TxnRequest{Compare: createdAt(key, created), Success: []*etcdserverpb.RequestOp{putOp(key, lease)}}
}

// resignTxn is the transaction a leader deletes its key with.
func resignTxn(key string, created int64) *etcdserverpb.TxnRequest {
	return &etcdserverpb.TxnRequest{Compare: createdAt(key, created), Success: []*etcdserverpb.RequestOp{
		{Request: &etcdserverpb.RequestOp_RequestDeleteRange{RequestDeleteRange: &etcdserverpb.DeleteRangeRequest{Key: []byte(key)}}},
	}}
}

func memoryBackend(t *testing.T) server.Backend {
	t.Helper()
	_, backend, err := memory.New(t.Context(), &sync.WaitGroup{}, &drivers.Config{})
	if err != nil {
		t.Fatal(err)
	}
	return backend
}

// stored returns the key as the storage has it, nil when it is not there.
func stored(t *testing.T, backend server.Backend, key string) *server.KeyValue {
	t.Helper()
	_, kv, err := backend.Get(context.Background(), key, 0, false)
	if err != nil {
		t.Fatalf("get %s: %v", key, err)
	}
	return kv
}

// A transaction of a recipe writes under a lease the lessor has, or under
// none. A lease number below 2^30 is the time to live of a key of the old
// kind, never a session: the acquire of a mutex and the proclaim of a
// leader under the number 60 are refused with ErrLeaseNotFound and nothing
// is written. So are a lease the lessor does not have, and a lessor that
// fails, with its error.
func TestRecipeTxnRejectsLegacyLease(t *testing.T) {
	down := errors.New("storage is down")
	cases := []struct {
		name    string
		lease   int64
		lessor  askedLessor
		wantErr error
	}{
		{name: "the lease 60 of the old kind", lease: 60, lessor: askedLessor{exists: true}, wantErr: server.ErrLeaseNotFound},
		{name: "the highest number of the old kind", lease: server.FirstLeaseID - 1, lessor: askedLessor{exists: true}, wantErr: server.ErrLeaseNotFound},
		{name: "a lease the lessor does not have", lease: sessionLease, wantErr: server.ErrLeaseNotFound},
		{name: "a lessor that fails", lease: sessionLease, lessor: askedLessor{err: down}, wantErr: down},
		{name: "a lease the lessor has", lease: sessionLease, lessor: askedLessor{exists: true}},
		{name: "no lease", lease: 0},
	}
	for _, tc := range cases {
		t.Run(tc.name+"/acquire", func(t *testing.T) {
			backend := memoryBackend(t)
			kv := server.New(backend, &tc.lessor, "", 0, "")

			resp, err := kv.Txn(t.Context(), acquireTxn(lockKey, tc.lease))
			if !errors.Is(err, tc.wantErr) {
				t.Fatalf("answer %v, error %v; want the error %v", resp, err, tc.wantErr)
			}
			if kv := stored(t, backend, lockKey); (kv != nil) != (tc.wantErr == nil) {
				t.Errorf("the key in the storage is %v after the error %v", kv, err)
			}
		})
		t.Run(tc.name+"/proclaim", func(t *testing.T) {
			backend := memoryBackend(t)
			created, err := backend.Create(t.Context(), lockKey, []byte("first"), 0)
			if err != nil {
				t.Fatal(err)
			}
			kv := server.New(backend, &tc.lessor, "", 0, "")

			resp, err := kv.Txn(t.Context(), proclaimTxn(lockKey, created, tc.lease))
			if !errors.Is(err, tc.wantErr) {
				t.Fatalf("answer %v, error %v; want the error %v", resp, err, tc.wantErr)
			}
			if kv := stored(t, backend, lockKey); (kv.ModRevision != created) != (tc.wantErr == nil) {
				t.Errorf("the key in the storage is %+v after the error %v", kv, err)
			}
		})
	}
}
