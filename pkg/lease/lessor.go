// Package lease keeps the leases of the etcd API as records in the storage
// of kine, so that every kine on one database sees the same leases.
package lease

import (
	"context"
	"errors"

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

// errNoFreeID is returned by Grant when every number it tried is taken.
var errNoFreeID = status.Error(codes.Unavailable, "etcdserver: no free lease ID found")

// Lessor grants, renews and revokes leases.
type Lessor struct {
	storage server.Backend
	newID   func() int64
}

// New returns a Lessor that keeps its leases in the storage.
func New(storage server.Backend) *Lessor {
	return &Lessor{storage: storage, newID: randomID}
}

func (l *Lessor) Grant(ctx context.Context, ttl int64) (int64, error) {
	if ttl < 1 || ttl > maxTTL {
		return 0, server.ErrLeaseTTLTooLarge
	}
	for range grantAttempts {
		id := l.newID()
		// the record is under no lease: the key expiry would delete it otherwise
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
	_, record, err := l.storage.Get(ctx, recordKey(id), 0, false)
	if err != nil {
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
	if _, _, renewed, err := l.storage.Update(ctx, record.Key, record.Value, record.ModRevision, 0); err != nil {
		return 0, err
	} else if !renewed {
		return 0, errors.New("lease keep alive is not supported")
	}
	return ttl, nil
}

func (l *Lessor) Revoke(ctx context.Context, id int64) error {
	return errors.New("lease revoke is not supported")
}
