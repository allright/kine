// Package lease keeps the leases of the etcd API as records in the storage
// of kine, so that every kine on one database sees the same leases.
package lease

import (
	"context"
	"errors"
	"math/rand/v2"
	"sync"
	"time"

	"github.com/k3s-io/kine/pkg/server"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// explicit interface check
var _ server.Lessor = (*Lessor)(nil)

// grantAttempts is how many lease numbers Grant tries before it gives up.
const grantAttempts = 10

// maxTTL is the longest time to live of a lease, in seconds: a longer one
// could be taken for a lease number where a number of the old kind is a
// time to live.
const maxTTL = server.FirstLeaseID - 1

// renewAttempts is how many times Renew tries to write the record while
// other writers get ahead of it.
const renewAttempts = 5

// revokeAttempts is how many times Revoke tries to delete the record while
// renewals get ahead of it.
const revokeAttempts = 5

// maxLeases is how many live leases the lessor knows of before it refuses
// to grant another one: every lease is a record in the storage and a timer
// in every kine.
const maxLeases = 10_000

// maxEnded is how many ended leases the lessor remembers between two
// reconciles.
const maxEnded = maxLeases

// errTooManyLeases is returned by Grant at the limit of live leases.
var errTooManyLeases = status.Error(codes.ResourceExhausted, "etcdserver: too many leases")

// errNoFreeID is returned by Grant when every number it tried is taken.
var errNoFreeID = status.Error(codes.Unavailable, "etcdserver: no free lease ID found")

// errRenewOvertaken is returned by Renew when other writers of the record
// got ahead of every try. It is an error and not a time to live of 0: the
// lease is there.
var errRenewOvertaken = status.Error(codes.Unavailable, "etcdserver: lease renewal overtaken by other renewals")

// errRevokeOvertaken is returned by Revoke when renewals of the lease got
// ahead of every try: the lease is still there.
var errRevokeOvertaken = status.Error(codes.Unavailable, "etcdserver: lease revoke overtaken by renewals")

// errKeysNotSeen is returned by Revoke when the lease is ended and the
// caller has stopped waiting before the lessor got the events up to the end
// of the lease: a key of the lease it has not seen yet is deleted when its
// event comes, after this answer.
func errKeysNotSeen(cause error) error {
	return status.Errorf(status.FromContextError(cause).Code(), "etcdserver: lease is revoked, but its keys are not all seen deleted yet: %v", cause)
}

// Lessor grants, renews and revokes leases, and ends the ones that are not
// renewed in their time to live.
type Lessor struct {
	storage server.Backend
	newID   func() int64

	// mu guards the leases and the queue.
	mu sync.Mutex
	// leases are the leases the lessor has seen in the storage, by number.
	leases map[int64]*lease
	// granted are the leases granted by this lessor: it ends them first.
	granted map[int64]struct{}
	// broken are the records that hold no time to live, with the revision
	// each was reported at: the log has one line for a write of a record.
	broken map[int64]int64
	// keys are the keys under the leases.
	keys keyIndex
	// ended are the leases whose record the lessor has seen deleted, with the
	// revision of the delete: a record read before the delete and looked at
	// after it is not a lease. A reconcile drops the ones ended before the
	// reconcile before it.
	ended map[int64]int64
	// reconciled is the revision up to which the last reconcile has read
	// the leases.
	reconciled int64
	// following tells that Run was called: the lessor gets the events.
	following bool
	// applied is the revision up to which the lessor has taken note of the
	// writes of the storage.
	applied int64
	// waits are the callers that wait for applied to get to a revision.
	waits []revisionWait
	// doomed are the keys of the leases this lessor has ended, with the
	// revision each was under its lease at: the sweep deletes them.
	doomed map[string]int64
	// unconfirmed are the leases that have keys and are not in the memory
	// of the lessor: the sweep asks the storage about each.
	unconfirmed map[int64]struct{}
	// sweep tells the sweep that it has work.
	sweep chan struct{}
	// down tells that the storage has failed a request of the lessor and has
	// answered none since.
	down bool
	// downSince is when the trouble with the storage the log has a line of has
	// begun, an outage or the end of the watch; zero when it is over.
	downSince time.Time
	// heldUntil is the end of the time for renewals after the last outage:
	// no lease is ended before it.
	heldUntil time.Time
	// orphaned are the leases ended by another kine that had keys then,
	// with the time at which the lessor looks at what is left of them.
	orphaned map[int64]time.Time
	// queue holds the times at which the leases are to be looked at.
	queue dueQueue
	// wake tells the expiry that the queue has a new entry.
	wake chan struct{}
	// jitter is the part of the grace period drawn at the start, so that
	// the other lessors do not all try at one moment.
	jitter time.Duration
	// limit is how many live leases there may be.
	limit int
}

// New returns a Lessor that keeps its leases in the storage. It ends no
// lease until Run is called.
func New(storage server.Backend) *Lessor {
	return &Lessor{
		storage:     storage,
		newID:       randomID,
		leases:      map[int64]*lease{},
		granted:     map[int64]struct{}{},
		broken:      map[int64]int64{},
		keys:        newKeyIndex(),
		ended:       map[int64]int64{},
		doomed:      map[string]int64{},
		unconfirmed: map[int64]struct{}{},
		sweep:       make(chan struct{}, 1),
		orphaned:    map[int64]time.Time{},
		jitter:      rand.N(maxJitter),
		limit:       maxLeases,
		wake:        make(chan struct{}, 1),
	}
}

// Run follows the leases of the storage, ends the ones that are not renewed
// and deletes the keys of the ended ones, until the context is done. Each
// of the three has a loop of its own: a slow delete of keys holds up
// neither the events nor the end of another lease.
func (l *Lessor) Run(ctx context.Context) {
	l.mu.Lock()
	l.following = true
	l.mu.Unlock()
	var loops sync.WaitGroup
	loops.Go(func() { l.runExpiry(ctx) })
	loops.Go(func() { l.runSweep(ctx) })
	l.runFeed(ctx)
	loops.Wait()
}

func (l *Lessor) Grant(ctx context.Context, ttl int64) (int64, error) {
	if ttl < 1 || ttl > maxTTL {
		return 0, server.ErrLeaseTTLTooLarge
	}
	if l.atLimit() {
		return 0, errTooManyLeases
	}
	for range grantAttempts {
		id := l.newID()
		// the record is under no lease: the key expiry would delete it otherwise
		revision, err := l.storage.Create(ctx, recordKey(id), recordValue(ttl), 0)
		if errors.Is(err, server.ErrKeyExists) {
			continue
		}
		if err != nil {
			return 0, err
		}
		// not left to the watch: the time to live counts from the grant
		l.own(id, ttl, revision)
		return id, nil
	}
	return 0, errNoFreeID
}

// atLimit tells whether the lessor knows of as many live leases as there
// may be. It counts what it has seen: leases another kine has granted a
// moment ago are not in the count yet.
func (l *Lessor) atLimit() bool {
	l.mu.Lock()
	defer l.mu.Unlock()
	return len(l.leases) >= l.limit
}

func (l *Lessor) Renew(ctx context.Context, id int64) (int64, error) {
	// a number of the old kind is the time to live of one key, not a lease
	if server.IsLegacyLease(id) {
		return 0, nil
	}
	key := recordKey(id)
	for range renewAttempts {
		_, record, err := l.storage.Get(ctx, key, 0, false)
		if err != nil {
			l.storageFailed(ctx, err)
			return 0, err
		}
		if record == nil {
			return 0, nil
		}
		ttl, err := recordTTL(record)
		if err != nil {
			return 0, err
		}
		// the condition keeps a lease that was revoked meanwhile from coming back
		revision, _, renewed, err := l.storage.Update(ctx, key, record.Value, record.ModRevision, 0)
		if err != nil {
			l.storageFailed(ctx, err)
			return 0, err
		}
		l.storageAnswered()
		if renewed {
			// not left to the watch: its event may be late, and the lessor
			// would try to end the lease at the revision before the renewal
			l.observe(id, ttl, revision)
			return ttl, nil
		}
		// another writer got to the record first: see what it is now
	}
	return 0, errRenewOvertaken
}

func (l *Lessor) Revoke(ctx context.Context, id int64) error {
	if server.IsLegacyLease(id) {
		return server.ErrLeaseNotFound
	}
	// the keys first: who sees the lease gone finds no key of it
	l.deleteKeys(ctx, l.keysOf(id))
	for range revokeAttempts {
		revision, record, revoked, err := l.storage.Delete(ctx, recordKey(id), 0)
		if err != nil {
			return err
		}
		if revoked {
			// not left to the watch: the lease does not count as live any more
			l.gone(id, revision)
			// a key written through another kine may be on its way here
			if err := l.waitApplied(ctx, revision); err != nil {
				return errKeysNotSeen(err)
			}
			// the keys a delete has failed for, or seen meanwhile
			l.deleteKeys(ctx, l.keysOf(id))
			return nil
		}
		if record == nil {
			return server.ErrLeaseNotFound
		}
		// the record was written after the storage has read it: it is still there
	}
	return errRevokeOvertaken
}

// Exists tells whether the lease is there: by what the lessor knows, and
// for a lease it does not know by one read of the storage. A lease found
// there was only missed, it is taken with its whole time to live. A number
// of the old kind is the time to live of one key, not a lease.
func (l *Lessor) Exists(ctx context.Context, id int64) (bool, error) {
	if server.IsLegacyLease(id) {
		return false, nil
	}
	if l.knows(id) {
		return true, nil
	}
	_, record, err := l.storage.Get(ctx, recordKey(id), 0, false)
	if err != nil || record == nil {
		return false, err
	}
	if l.endedSince(id, record.ModRevision) {
		// the lease was ended after the read
		return false, nil
	}
	l.note(record)
	return true, nil
}

// knows tells whether the lease is in the memory of the lessor.
func (l *Lessor) knows(id int64) bool {
	l.mu.Lock()
	defer l.mu.Unlock()
	_, known := l.leases[id]
	return known
}
