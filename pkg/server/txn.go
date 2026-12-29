package server

import (
	"go.etcd.io/etcd/api/v3/etcdserverpb"
)

// singleKeyTxn is a transaction that compares the create or the mod revision
// of one key and, where the comparison holds, writes that key at most once.
// Everything else in it is reads. The lock and election recipes of the etcd
// client send nothing else.
type singleKeyTxn struct {
	key    string
	target etcdserverpb.Compare_CompareTarget
	// revision is what the key is compared with; 0 asks for a key that is
	// not there.
	revision int64
	// put or del is the write where the comparison holds; both may be nil.
	put              *etcdserverpb.PutRequest
	del              *etcdserverpb.DeleteRangeRequest
	success, failure []*etcdserverpb.RequestOp
}

// parseSingleKeyTxn takes the transaction if it is one of a single key that
// kine can run as a whole.
func parseSingleKeyTxn(txn *etcdserverpb.TxnRequest) (singleKeyTxn, bool) {
	if len(txn.Compare) != 1 {
		return singleKeyTxn{}, false
	}
	t, ok := parseCompare(txn.Compare[0])
	if !ok {
		return singleKeyTxn{}, false
	}
	t.success, t.failure = txn.Success, txn.Failure
	for _, op := range txn.Success {
		if !t.takeSuccess(op) {
			return singleKeyTxn{}, false
		}
	}
	for _, op := range txn.Failure {
		if !isPlainRead(op.GetRequestRange()) {
			return singleKeyTxn{}, false
		}
	}
	return t, true
}

func parseCompare(c *etcdserverpb.Compare) (singleKeyTxn, bool) {
	t := singleKeyTxn{key: string(c.Key), target: c.Target}
	switch c.Target {
	case etcdserverpb.Compare_CREATE:
		t.revision = c.GetCreateRevision()
	case etcdserverpb.Compare_MOD:
		t.revision = c.GetModRevision()
	default:
		return t, false
	}
	return t, c.Result == etcdserverpb.Compare_EQUAL && len(c.Key) != 0 && len(c.RangeEnd) == 0 && t.revision >= 0
}

// takeSuccess takes an operation of the branch where the comparison holds:
// a read, or the one write of the compared key.
func (t *singleKeyTxn) takeSuccess(op *etcdserverpb.RequestOp) bool {
	if isPlainRead(op.GetRequestRange()) {
		return true
	}
	if t.put != nil || t.del != nil {
		return false
	}
	if put := op.GetRequestPut(); put != nil {
		t.put = put
		return string(put.Key) == t.key && !put.PrevKv && !put.IgnoreValue && !put.IgnoreLease
	}
	if del := op.GetRequestDeleteRange(); del != nil {
		t.del = del
		// a key that is not there cannot be deleted
		return string(del.Key) == t.key && len(del.RangeEnd) == 0 && !del.PrevKv && t.revision != 0
	}
	return false
}

// isPlainRead tells whether the read is one kine answers, at the revision
// of the transaction.
func isPlainRead(r *etcdserverpb.RangeRequest) bool {
	return r != nil && r.Revision == 0 && checkRangeOptions(r) == nil
}
