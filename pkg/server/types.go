package server

import (
	"context"
	"database/sql"
	"fmt"
	"strconv"

	"github.com/k3s-io/kine/pkg/query"
	"go.etcd.io/etcd/api/v3/v3rpc/rpctypes"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

var (
	ErrNotSupported = status.Error(codes.InvalidArgument, "etcdserver: unsupported operations in txn request")
	ErrInvalidWatch = status.Error(codes.InvalidArgument, "etcdserver: unsupported options in watch request")

	ErrKeyExists     = rpctypes.ErrGRPCDuplicateKey
	ErrCompacted     = rpctypes.ErrGRPCCompacted
	ErrFutureRev     = rpctypes.ErrGRPCFutureRev
	ErrNoLeader      = rpctypes.ErrGRPCNoLeader
	ErrGRPCUnhealthy = rpctypes.ErrGRPCUnhealthy
)

func NewErrSQLInsertFailed(err error) error {
	return status.Error(codes.Unavailable, "etcdserver: failed to insert row: "+err.Error())
}

const (
	HealthKey = `/registry/health`
	HealthVal = `{"health":"true"}`
)

type Backend interface {
	Start(ctx context.Context) error
	Get(ctx context.Context, key string, revision int64, keysOnly bool) (int64, *KeyValue, error)
	Create(ctx context.Context, key string, value []byte, lease int64) (int64, error)
	Delete(ctx context.Context, key string, revision int64) (int64, *KeyValue, bool, error)
	List(ctx context.Context, key, end string, limit, revision int64, keysOnly bool) (int64, []*KeyValue, error)
	ListStream(ctx context.Context, key, end string, limit, revision int64, keysOnly bool) ListResult
	Count(ctx context.Context, key, end string, revision int64) (int64, int64, error)
	Update(ctx context.Context, key string, value []byte, revision, lease int64) (int64, *KeyValue, bool, error)
	Watch(ctx context.Context, revision int64) WatchResult
	DbSize(ctx context.Context) (int64, error)
	CurrentRevision(ctx context.Context) (int64, error)
	Compact(ctx context.Context, revision int64) (int64, error)
}

// RevisionWaiter is implemented by a backend that hands out events strictly in
// the order of revisions. The settled revision is the revision up to which
// every row has been seen and its event sent to watchers; no event at or
// below it can still appear.
type RevisionWaiter interface {
	// WaitSettled returns when the settled revision has reached rev.
	// The only error is the one of the context.
	WaitSettled(ctx context.Context, rev int64) error
	// SettledRevision returns the settled revision, once the backend has
	// read the log that was there when it started.
	SettledRevision(ctx context.Context) (int64, error)
	// StoredRevision returns the highest revision the storage holds now.
	// It is read from the storage itself, not remembered from the last
	// look: a row written through another server a moment ago is in it.
	StoredRevision(ctx context.Context) (int64, error)
}

type Dialect interface {
	ListCurrent(ctx context.Context, key, end string, limit int64, includeDeleted, keysOnly bool) (*sql.Rows, error)
	List(ctx context.Context, key, end string, limit, revision int64, includeDeleted, keysOnly bool) (*sql.Rows, error)
	CountCurrent(ctx context.Context, key, end string) (int64, int64, error)
	Count(ctx context.Context, key, end string, revision int64) (int64, int64, int64, error)
	CurrentRevision(ctx context.Context) (int64, error)
	After(ctx context.Context, key, end string, rev, limit int64) (*sql.Rows, error)
	PrepareAfter(ctx context.Context, limit int64) (*query.Stmt, error)
	QueryAfter(ctx context.Context, stmt *query.Stmt, rev int64) (*sql.Rows, error)
	Insert(ctx context.Context, key string, created, deleted bool, previousRevision int64, ttl int64, value []byte) (int64, error)
	DeleteRevision(ctx context.Context, revision int64) error
	GetCompactRevision(ctx context.Context) (int64, error)
	SetCompactRevision(ctx context.Context, revision int64) error
	Compact(ctx context.Context, from, to int64) (int64, error)
	PostCompact(ctx context.Context) error
	Fill(ctx context.Context, revision int64) error
	IsFill(key string) bool
	IsTxRetry(err error) bool
	BeginTx(ctx context.Context, opts *sql.TxOptions) (Transaction, error)
	GetSize(ctx context.Context) (int64, error)
	FillRetryDelay(ctx context.Context)
	TranslateStartKey(startKey string) string
}

type Transaction interface {
	Commit() error
	MustCommit()
	Rollback() error
	MustRollback()
	GetCompactRevision(ctx context.Context) (int64, error)
	SetCompactRevision(ctx context.Context, revision int64) error
	Compact(ctx context.Context, from, to int64) (int64, error)
	Insert(ctx context.Context, key string, created, deleted bool, previousRevision int64, ttl int64, value []byte) (int64, error)
	DeleteRevision(ctx context.Context, revision int64) error
	CurrentRevision(ctx context.Context) (int64, error)
}

type KeyValue struct {
	Key            string
	Value          []byte
	Version        int64
	CreateRevision int64
	ModRevision    int64
	Lease          int64
}

type EventBatch struct {
	Events     []*Event
	CurrentRev int64
}

func (e EventBatch) After(rev int64) EventBatch {
	events := e.Events
	for len(events) > 0 && events[0] != nil && events[0].KV.ModRevision <= rev {
		events = events[1:]
	}
	if len(events) != len(e.Events) {
		return EventBatch{Events: events, CurrentRev: e.CurrentRev}
	}
	return e
}

func (e EventBatch) String() string {
	return fmt.Sprintf("{current_rev:%d events:%v}", e.CurrentRev, e.Events)
}

type Event struct {
	Delete bool
	Create bool
	KV     *KeyValue
	PrevKV *KeyValue
}

func (e *Event) InRange(key, end string) bool {
	return e != nil && e.KV != nil && (key == "" || (end != "" && e.KV.Key >= key && e.KV.Key < end) || e.KV.Key == key)
}

func (e *Event) String() string {
	op := "="
	if e.Create {
		op = "+"
	} else if e.Delete {
		op = "-"
	}
	return fmt.Sprintf("%s%s@%d", op, e.KV.Key, e.KV.ModRevision)
}

type WatchResult struct {
	CurrentRevision int64
	CompactRevision int64
	Eventc          <-chan EventBatch
	Errorc          <-chan error
}

type ListResult struct {
	CurrentRevision int64
	KVc             <-chan *KeyValue
	Errorc          <-chan error
}

func unsupported(field string) error {
	return status.New(codes.Unimplemented, field+" is not implemented by kine").Err()
}

var (
	ErrLeaseNotFound    = rpctypes.ErrGRPCLeaseNotFound
	ErrLeaseTTLTooLarge = rpctypes.ErrGRPCLeaseTTLTooLarge
)

// FirstLeaseID is the lowest number of a lease that is kept by a Lessor.
// A lower number is a lease of the old kind: the time to live, in seconds,
// of the one key written with it.
const FirstLeaseID = 1 << 30

// IsLegacyLease reports whether the lease number is of the old kind.
func IsLegacyLease(id int64) bool {
	return id < FirstLeaseID
}

// Lessor grants leases and keeps them.
type Lessor interface {
	// Grant returns the number of a new lease with the time to live, in seconds.
	Grant(ctx context.Context, ttl int64) (id int64, err error)
	// Renew starts the time to live of the lease anew and returns it;
	// it returns 0 for a lease that does not exist.
	Renew(ctx context.Context, id int64) (ttl int64, err error)
	// Revoke ends the lease; it returns ErrLeaseNotFound for a lease that
	// does not exist.
	Revoke(ctx context.Context, id int64) error
	// Exists tells whether the lease is there. An error means that it is
	// not known, never that the lease is not there.
	Exists(ctx context.Context, id int64) (bool, error)
}

// LeaseRecordPrefix is where a Lessor stores the records of its leases: a
// lease exists while its record does.
const LeaseRecordPrefix = "/kine/leases/"

// LeaseRecordKey returns the key of the record of the lease.
func LeaseRecordKey(id int64) string {
	return LeaseRecordPrefix + strconv.FormatInt(id, 10)
}
