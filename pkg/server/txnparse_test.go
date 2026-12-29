package server

import (
	"testing"

	"go.etcd.io/etcd/api/v3/etcdserverpb"
)

func cmpOf(target etcdserverpb.Compare_CompareTarget, key string, revision int64) *etcdserverpb.Compare {
	c := &etcdserverpb.Compare{Key: []byte(key), Target: target, Result: etcdserverpb.Compare_EQUAL}
	switch target {
	case etcdserverpb.Compare_CREATE:
		c.TargetUnion = &etcdserverpb.Compare_CreateRevision{CreateRevision: revision}
	case etcdserverpb.Compare_MOD:
		c.TargetUnion = &etcdserverpb.Compare_ModRevision{ModRevision: revision}
	case etcdserverpb.Compare_VERSION:
		c.TargetUnion = &etcdserverpb.Compare_Version{Version: revision}
	}
	return c
}

func created(key string, revision int64) *etcdserverpb.Compare {
	return cmpOf(etcdserverpb.Compare_CREATE, key, revision)
}

func opPut(put *etcdserverpb.PutRequest) *etcdserverpb.RequestOp {
	return &etcdserverpb.RequestOp{Request: &etcdserverpb.RequestOp_RequestPut{RequestPut: put}}
}

func opRange(r *etcdserverpb.RangeRequest) *etcdserverpb.RequestOp {
	return &etcdserverpb.RequestOp{Request: &etcdserverpb.RequestOp_RequestRange{RequestRange: r}}
}

func opDelete(del *etcdserverpb.DeleteRangeRequest) *etcdserverpb.RequestOp {
	return &etcdserverpb.RequestOp{Request: &etcdserverpb.RequestOp_RequestDeleteRange{RequestDeleteRange: del}}
}

func putOf(key string) *etcdserverpb.RequestOp {
	return opPut(&etcdserverpb.PutRequest{Key: []byte(key), Value: []byte("v"), Lease: FirstLeaseID + 1})
}

func getOf(key string) *etcdserverpb.RequestOp {
	return opRange(&etcdserverpb.RangeRequest{Key: []byte(key)})
}

// oldestOf is the read of the oldest key of the queue, as the mutex sends it.
func oldestOf(prefix string) *etcdserverpb.RequestOp {
	return opRange(&etcdserverpb.RangeRequest{
		Key: []byte(prefix), RangeEnd: []byte(prefix + "\xff"), Limit: 1,
		SortTarget: etcdserverpb.RangeRequest_CREATE, SortOrder: etcdserverpb.RangeRequest_ASCEND,
	})
}

func deleteOf(key string) *etcdserverpb.RequestOp {
	return opDelete(&etcdserverpb.DeleteRangeRequest{Key: []byte(key)})
}

func ops(list ...*etcdserverpb.RequestOp) []*etcdserverpb.RequestOp { return list }

func txnOf(compare *etcdserverpb.Compare, success, failure []*etcdserverpb.RequestOp) *etcdserverpb.TxnRequest {
	return &etcdserverpb.TxnRequest{Compare: []*etcdserverpb.Compare{compare}, Success: success, Failure: failure}
}

// The four transactions of the etcd lock and election recipes are taken,
// with the key, the revision compared with and the one write they hold. A
// transaction that compares more or otherwise, writes more than the one
// compared key, writes where the comparison fails, or asks a read or a write
// for what kine does not do, is not taken.
func TestParseSingleKeyTxn(t *testing.T) {
	const key, other = "/lock/1f", "/lock/2a"
	type parsed struct {
		key      string
		target   etcdserverpb.Compare_CompareTarget
		revision int64
		put, del bool
	}
	create, mod := etcdserverpb.Compare_CREATE, etcdserverpb.Compare_MOD
	accepted := []struct {
		name string
		txn  *etcdserverpb.TxnRequest
		want parsed
	}{
		{"acquire of a mutex", txnOf(created(key, 0), ops(putOf(key), oldestOf("/lock/")), ops(getOf(key), oldestOf("/lock/"))), parsed{key, create, 0, true, false}},
		{"campaign", txnOf(created(key, 0), ops(putOf(key)), ops(getOf(key))), parsed{key, create, 0, true, false}},
		{"proclaim", txnOf(created(key, 7), ops(putOf(key)), nil), parsed{key, create, 7, true, false}},
		{"resign", txnOf(created(key, 7), ops(deleteOf(key)), nil), parsed{key, create, 7, false, true}},
		{"mod revision with a put and a read", txnOf(cmpOf(mod, key, 7), ops(putOf(key), getOf(key)), nil), parsed{key, mod, 7, true, false}},
		{"reads only", txnOf(created(key, 7), ops(getOf(key)), ops(getOf(other))), parsed{key, create, 7, false, false}},
	}
	for _, tc := range accepted {
		t.Run(tc.name, func(t *testing.T) {
			got, ok := parseSingleKeyTxn(tc.txn)
			if !ok {
				t.Fatal("the transaction is not taken")
			}
			if is := (parsed{got.key, got.target, got.revision, got.put != nil, got.del != nil}); is != tc.want {
				t.Errorf("parsed as %+v, want %+v", is, tc.want)
			}
			if len(got.success) != len(tc.txn.Success) || len(got.failure) != len(tc.txn.Failure) {
				t.Errorf("%d and %d operations kept, want %d and %d", len(got.success), len(got.failure), len(tc.txn.Success), len(tc.txn.Failure))
			}
		})
	}

	notEqual := created(key, 0)
	notEqual.Result = etcdserverpb.Compare_GREATER
	ranged := created(key, 0)
	ranged.RangeEnd = []byte("/lock0")
	refused := map[string]*etcdserverpb.TxnRequest{
		"no comparison":                         {Success: ops(putOf(key), getOf(key))},
		"two comparisons":                       {Compare: []*etcdserverpb.Compare{created(key, 0), created(other, 0)}, Success: ops(putOf(key))},
		"a comparison other than equal":         txnOf(notEqual, ops(putOf(key)), ops(getOf(key))),
		"a comparison of the version":           txnOf(cmpOf(etcdserverpb.Compare_VERSION, key, 0), ops(putOf(key), getOf(key)), nil),
		"a comparison of a range of keys":       txnOf(ranged, ops(putOf(key)), ops(getOf(key))),
		"a comparison of the empty key":         txnOf(created("", 0), ops(putOf("")), ops(getOf(key))),
		"a negative revision":                   txnOf(created(key, -1), ops(putOf(key)), nil),
		"a write of another key":                txnOf(created(key, 0), ops(putOf(other)), ops(getOf(key))),
		"a delete of another key":               txnOf(created(key, 7), ops(deleteOf(other)), nil),
		"two writes":                            txnOf(created(key, 7), ops(putOf(key), deleteOf(key)), nil),
		"a write where the comparison fails":    txnOf(created(key, 7), ops(getOf(key)), ops(putOf(key))),
		"a delete where the comparison fails":   txnOf(created(key, 0), ops(putOf(key)), ops(deleteOf(key))),
		"reads only of a key that is not there": txnOf(created(key, 0), ops(getOf(key)), ops(getOf(key))),
		"a delete of a key that is not there":   txnOf(created(key, 0), ops(deleteOf(key)), nil),
		"a delete of a range":                   txnOf(created(key, 7), ops(opDelete(&etcdserverpb.DeleteRangeRequest{Key: []byte(key), RangeEnd: []byte("/lock0")})), nil),
		"a delete that returns the key":         txnOf(created(key, 7), ops(opDelete(&etcdserverpb.DeleteRangeRequest{Key: []byte(key), PrevKv: true})), nil),
		"a put that returns the key":            txnOf(created(key, 0), ops(opPut(&etcdserverpb.PutRequest{Key: []byte(key), PrevKv: true})), ops(getOf(key))),
		"a put that keeps the value":            txnOf(created(key, 7), ops(opPut(&etcdserverpb.PutRequest{Key: []byte(key), IgnoreValue: true})), nil),
		"a put that keeps the lease":            txnOf(created(key, 7), ops(opPut(&etcdserverpb.PutRequest{Key: []byte(key), IgnoreLease: true})), nil),
		"a read at a revision":                  txnOf(created(key, 0), ops(putOf(key)), ops(opRange(&etcdserverpb.RangeRequest{Key: []byte(key), Revision: 5}))),
		"a read sorted by key":                  txnOf(created(key, 0), ops(putOf(key), opRange(&etcdserverpb.RangeRequest{Key: []byte(key), RangeEnd: []byte("/lock0"), SortTarget: etcdserverpb.RangeRequest_KEY, SortOrder: etcdserverpb.RangeRequest_DESCEND})), nil),
		"a transaction inside":                  txnOf(created(key, 0), ops(putOf(key), &etcdserverpb.RequestOp{Request: &etcdserverpb.RequestOp_RequestTxn{RequestTxn: &etcdserverpb.TxnRequest{}}}), nil),
		"an empty operation":                    txnOf(created(key, 0), ops(putOf(key), &etcdserverpb.RequestOp{}), nil),
	}
	for name, txn := range refused {
		t.Run(name, func(t *testing.T) {
			if got, ok := parseSingleKeyTxn(txn); ok {
				t.Errorf("the transaction is taken as %+v, want it refused", got)
			}
		})
	}
}
