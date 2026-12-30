package server

import (
	"bytes"
	"context"
	"errors"
	"time"

	"github.com/sirupsen/logrus"
	"go.etcd.io/etcd/api/v3/etcdserverpb"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

// maxTxnAttempts bounds how often a transaction is worked out anew when
// its key is written by others between its steps.
const maxTxnAttempts = 5

// undoTimeout bounds the delete of a key whose transaction is not answered.
const undoTimeout = 2 * time.Second

// errKeyChanged says that the key was written between two steps of a
// transaction: the transaction has to be worked out anew.
var errKeyChanged = errors.New("key was written during the transaction")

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
	if t.revision == 0 && t.put == nil {
		// nothing sends it: a key that is not there is asked for to create it
		return singleKeyTxn{}, false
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
	// kine keeps its own compact revision under the key a client knows: the
	// put and the delete of a client go to another key, a transaction is
	// not led there
	if bytes.Equal(c.Key, compactRevKey) {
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
		return string(del.Key) == t.key && len(del.RangeEnd) == 0 && !del.PrevKv
	}
	return false
}

// isPlainRead tells whether the read is one kine answers, at the revision
// of the transaction.
func isPlainRead(r *etcdserverpb.RangeRequest) bool {
	return r != nil && r.Revision == 0 && checkRangeOptions(r) == nil
}

// holds tells whether the comparison with a revision holds for the key as
// it was read.
func (t *singleKeyTxn) holds(kv *KeyValue) bool {
	if kv == nil {
		return false
	}
	if t.target == etcdserverpb.Compare_CREATE {
		return kv.CreateRevision == t.revision
	}
	return kv.ModRevision == t.revision
}

// singleKeyTxn runs the transaction. The comparison and the write are one
// step for the storage: the write names the revision it replaces.
func (l *LimitedServer) singleKeyTxn(ctx context.Context, t singleKeyTxn) (*etcdserverpb.TxnResponse, error) {
	if t.revision == 0 && l.waiter == nil {
		// the answer about a key that is not there has to wait for the order
		// of revisions, which this backend does not keep
		return nil, ErrNotSupported
	}
	if t.put != nil {
		if err := l.checkSessionLease(ctx, t.put.Lease); err != nil {
			return nil, err
		}
	}
	attempt := l.compareTxn
	if t.revision == 0 {
		attempt = l.createTxn
	}
	for range maxTxnAttempts {
		resp, err := attempt(ctx, t)
		if err != errKeyChanged {
			return resp, err
		}
	}
	return nil, status.Errorf(codes.Unavailable, "etcdserver: key was written during each of %d attempts of the transaction", maxTxnAttempts)
}

// checkSessionLease refuses a write of a recipe under a lease that is not
// there. A number of the old kind is refused as well: it is the time to live
// of a key of kube-apiserver, and two sessions that wrote under one such
// number would share their key.
func (l *LimitedServer) checkSessionLease(ctx context.Context, lease int64) error {
	if lease != 0 && IsLegacyLease(lease) {
		return ErrLeaseNotFound
	}
	return l.checkLease(ctx, lease)
}

// createTxn runs a transaction that creates its key when the key is not
// there.
func (l *LimitedServer) createTxn(ctx context.Context, t singleKeyTxn) (*etcdserverpb.TxnResponse, error) {
	rev, err := l.backend.Create(ctx, t.key, t.put.Value, t.put.Lease)
	if err == nil {
		return l.answerCreate(ctx, t, rev)
	}
	if err != ErrKeyExists {
		return nil, err
	}
	rev, kv, err := l.backend.Get(ctx, t.key, 0, true)
	if err != nil {
		return nil, err
	}
	if kv == nil {
		// deleted since the create: the recipe takes the key from the read
		// of this branch without a look, an empty read is not an answer
		return nil, errKeyChanged
	}
	// the client takes the create revision of its key from this answer, as
	// it would from the answer of the create it has not seen: the wait is
	// for that revision, its place in the queue. The reads of the branch
	// are made at rev, the revision the key was read at, which is at or
	// above it; a rival below the create revision is in them, and what is
	// above it is not the business of this session.
	if err := l.waiter.WaitSettled(ctx, kv.CreateRevision); err != nil {
		return nil, err
	}
	// the key may be the one an earlier acquire of this session wrote under
	// a lease that has ended since, and be deleted right now: the lessor
	// answers from its memory, the record says it. A record that is there
	// now was there when the key was read: a lease does not come back.
	if err := l.checkLeaseStored(ctx, t.put.Lease); err != nil {
		return nil, err
	}
	return l.txnResponse(ctx, t, false, rev)
}

// answerCreate answers a transaction that has created its key at the
// revision. The client takes the revision of the answer for its place in
// the queue. It may learn it only when no row below it can still appear: a
// rival whose key commits late with a lower revision would otherwise not be
// in the read of this answer.
//
// When the answer fails, at the deadline of the client, at its cancel or at
// a read, the key stays under its lease, as in etcd when a transaction is
// applied and its answer is lost: the session finds the key when it asks
// again, and the key goes with the lease when the session gives up. A
// delete here could take the key from under that second acquire. Only a
// key written under a lease that is gone is deleted again. A lessor would
// do it too, but only once it has seen the key and has asked the storage
// about its lease, and until then the key would stand in the queue. No
// second acquire loses it: under that lease each is refused.
func (l *LimitedServer) answerCreate(ctx context.Context, t singleKeyTxn, rev int64) (*etcdserverpb.TxnResponse, error) {
	if err := l.waiter.WaitSettled(ctx, rev); err != nil {
		return nil, err
	}
	if err := l.checkLeaseStored(ctx, t.put.Lease); err != nil {
		if err == ErrLeaseNotFound {
			l.undoCreate(ctx, t.key, rev)
		}
		return nil, err
	}
	return l.txnResponse(ctx, t, true, rev)
}

// checkLeaseStored reads the record of the lease from the storage. The
// lessor answers from its memory, which may keep for a while a lease that
// another kine has ended. Once the revision of the key is settled, an end
// of the lease made before the key was written is there to read.
func (l *LimitedServer) checkLeaseStored(ctx context.Context, lease int64) error {
	if lease == 0 {
		return nil
	}
	_, record, err := l.backend.Get(ctx, LeaseRecordKey(lease), 0, true)
	if err != nil {
		return err
	}
	if record == nil {
		return ErrLeaseNotFound
	}
	return nil
}

// undoCreate deletes the key a transaction has created under a lease that
// has ended meanwhile: the lessor that ended the lease may not have seen
// the key. The client may be gone or out of time, so the delete has a time
// of its own. A key that is not deleted is left to the look of the lessors
// for keys without a lease.
func (l *LimitedServer) undoCreate(ctx context.Context, key string, rev int64) {
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), undoTimeout)
	defer cancel()
	if _, _, deleted, err := l.backend.Delete(ctx, key, rev); err != nil || !deleted {
		logrus.Warnf("key %s created at revision %d under a lease that has ended is left to the lessor: deleted=%v, err=%v", key, rev, deleted, err)
	}
}

// compareTxn runs a transaction that reads its key, compares it and writes
// it on the condition that it is still at the revision that was read.
func (l *LimitedServer) compareTxn(ctx context.Context, t singleKeyTxn) (*etcdserverpb.TxnResponse, error) {
	rev, kv, err := l.backend.Get(ctx, t.key, 0, true)
	if err != nil {
		return nil, err
	}
	if !t.holds(kv) {
		return l.txnResponse(ctx, t, false, rev)
	}
	written := true
	switch {
	case t.put != nil:
		rev, _, written, err = l.backend.Update(ctx, t.key, t.put.Value, kv.ModRevision, t.put.Lease)
	case t.del != nil:
		rev, _, written, err = l.backend.Delete(ctx, t.key, kv.ModRevision)
	}
	if err != nil {
		return nil, err
	}
	if !written {
		return nil, errKeyChanged
	}
	return l.txnResponse(ctx, t, true, rev)
}

// txnResponse answers the operations of the branch in their order. The
// reads are made at the revision of the transaction: the one of its write,
// or the one its key was read at.
func (l *LimitedServer) txnResponse(ctx context.Context, t singleKeyTxn, succeeded bool, rev int64) (*etcdserverpb.TxnResponse, error) {
	header := &etcdserverpb.ResponseHeader{Revision: rev}
	branch := t.failure
	if succeeded {
		branch = t.success
	}
	responses := make([]*etcdserverpb.ResponseOp, len(branch))
	for i, op := range branch {
		switch {
		case op.GetRequestPut() != nil:
			responses[i] = &etcdserverpb.ResponseOp{Response: &etcdserverpb.ResponseOp_ResponsePut{
				ResponsePut: &etcdserverpb.PutResponse{Header: header},
			}}
		case op.GetRequestDeleteRange() != nil:
			responses[i] = &etcdserverpb.ResponseOp{Response: &etcdserverpb.ResponseOp_ResponseDeleteRange{
				ResponseDeleteRange: &etcdserverpb.DeleteRangeResponse{Header: header, Deleted: 1},
			}}
		default:
			read, err := l.readAt(ctx, op.GetRequestRange(), rev)
			if err != nil {
				return nil, err
			}
			responses[i] = &etcdserverpb.ResponseOp{Response: &etcdserverpb.ResponseOp_ResponseRange{ResponseRange: read}}
		}
	}
	return &etcdserverpb.TxnResponse{Header: header, Succeeded: succeeded, Responses: responses}, nil
}

// readAt answers a read of a transaction at the revision of the transaction.
func (l *LimitedServer) readAt(ctx context.Context, r *etcdserverpb.RangeRequest, rev int64) (*etcdserverpb.RangeResponse, error) {
	at := proto.CloneOf(r)
	at.Revision = rev
	resp, err := l.Range(ctx, at)
	if err != nil {
		return nil, err
	}
	return &etcdserverpb.RangeResponse{
		Header: &etcdserverpb.ResponseHeader{Revision: rev},
		Kvs:    toKVs(resp.Kvs...),
		More:   resp.More,
		Count:  resp.Count,
	}, nil
}
