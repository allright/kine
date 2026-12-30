// Package lease keeps the leases of the etcd API as records in the storage
// of kine, so that every kine on one database sees the same leases.
package lease

import (
	"context"
	"errors"
	"sync"
	"time"

	"github.com/k3s-io/kine/pkg/server"
	"github.com/sirupsen/logrus"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// explicit interface check
var _ server.Lessor = (*Lessor)(nil)

const (
	// maxTTL keeps a time to live below the lease numbers: a lower number is
	// a lease of the old kind, the time to live of one key.
	maxTTL = server.FirstLeaseID - 1
	// maxLeases bounds the list every kine reads once a second.
	maxLeases     = 10_000
	grantAttempts = 10
	// writeAttempts bounds a renewal or a revoke that other writers of the
	// record get ahead of.
	writeAttempts = 5
)

var (
	errTooManyLeases = status.Error(codes.ResourceExhausted, "etcdserver: too many leases")
	errNoFreeID      = status.Error(codes.Unavailable, "etcdserver: no free lease ID found")
	errOvertaken     = status.Error(codes.Unavailable, "etcdserver: lease was written by others at every attempt")
)

// Lessor grants, renews and revokes leases, and ends the ones that are not
// renewed in their time to live. It keeps no lease in memory that the
// storage does not have: any kine may end a lease another one has granted.
type Lessor struct {
	storage server.Backend
	limit   int

	mu sync.Mutex
	// leases is what the last list of the storage had; only Run writes it.
	leases map[int64]lease
	// keys are the keys under leases, by the events seen.
	keys map[string]held
	// applied is the revision up to which the events are in keys; changed
	// is closed when it moves.
	applied int64
	changed chan struct{}
	running bool
	// down: the storage has failed a request and has not answered since.
	down bool
	// dirty: there may be leases the last list did not have.
	dirty bool
}

// New returns a Lessor that keeps its leases in the storage. It ends no
// lease until Run is called.
func New(storage server.Backend) *Lessor {
	return &Lessor{
		storage: storage,
		limit:   maxLeases,
		leases:  map[int64]lease{},
		keys:    map[string]held{},
		changed: make(chan struct{}),
	}
}

// Run ends the leases that are not renewed and deletes the keys of ended
// leases, until the context is done.
func (l *Lessor) Run(ctx context.Context) {
	l.mu.Lock()
	l.running = true
	l.mu.Unlock()

	// apart from the tick: a slow storage must not hold up the events, which
	// every other watch of this kine waits behind
	var feed sync.WaitGroup
	feed.Go(func() { l.followKeys(ctx) })
	defer feed.Wait()

	ticker := time.NewTicker(tickInterval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			request, cancel := context.WithTimeout(ctx, requestTimeout)
			if err := l.tick(request); err != nil {
				l.failed(ctx, err)
			}
			cancel()
		}
	}
}

func (l *Lessor) Grant(ctx context.Context, ttl int64) (int64, error) {
	if ttl < 1 || ttl > maxTTL {
		return 0, server.ErrLeaseTTLTooLarge
	}
	l.mu.Lock()
	full := len(l.leases) >= l.limit
	l.mu.Unlock()
	if full {
		return 0, errTooManyLeases
	}
	for range grantAttempts {
		id := randomID()
		_, err := l.storage.Create(ctx, recordKey(id), recordValue(ttl), 0)
		if errors.Is(err, server.ErrKeyExists) {
			continue
		}
		if err != nil {
			return 0, err
		}
		return id, nil
	}
	return 0, errNoFreeID
}

func (l *Lessor) Renew(ctx context.Context, id int64) (int64, error) {
	if server.IsLegacyLease(id) {
		return 0, nil
	}
	key := recordKey(id)
	for range writeAttempts {
		_, record, err := l.storage.Get(ctx, key, 0, false)
		if err != nil {
			l.failed(ctx, err)
			return 0, err
		}
		if record == nil {
			return 0, nil
		}
		ttl, err := recordTTL(record)
		if err != nil {
			return 0, err
		}
		// at the revision read: a lease ended meanwhile does not come back
		_, _, renewed, err := l.storage.Update(ctx, key, record.Value, record.ModRevision, 0)
		if err != nil {
			l.failed(ctx, err)
			return 0, err
		}
		if renewed {
			return ttl, nil
		}
	}
	return 0, errOvertaken
}

func (l *Lessor) Revoke(ctx context.Context, id int64) error {
	if server.IsLegacyLease(id) {
		return server.ErrLeaseNotFound
	}
	for range writeAttempts {
		revision, record, revoked, err := l.storage.Delete(ctx, recordKey(id), 0)
		if err != nil {
			return err
		}
		if revoked {
			// a key written through another kine may be on its way here
			if err := l.waitApplied(ctx, revision); err != nil {
				return err
			}
			return l.deleteKeys(ctx, l.keysOf(id))
		}
		if record == nil {
			return server.ErrLeaseNotFound
		}
		// renewed between the read and the delete of the storage
	}
	return errOvertaken
}

// Exists reads the storage: another kine may have ended the lease a moment ago.
func (l *Lessor) Exists(ctx context.Context, id int64) (bool, error) {
	if server.IsLegacyLease(id) {
		return false, nil
	}
	_, record, err := l.storage.Get(ctx, recordKey(id), 0, true)
	return record != nil, err
}

// failed takes note of a request the storage has failed: the holders of
// the leases cannot renew them either. A caller that has given up is no
// failure of the storage.
func (l *Lessor) failed(ctx context.Context, err error) {
	if ctx.Err() != nil {
		return
	}
	l.mu.Lock()
	known := l.down
	l.down, l.dirty = true, true
	l.mu.Unlock()
	if !known {
		logrus.Warnf("No lease is ended until the storage answers again: %v", err)
	}
}
