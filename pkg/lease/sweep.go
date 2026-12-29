package lease

import (
	"context"
	"maps"
	"slices"
)

// runSweep deletes the keys of the ended leases, and asks the storage about
// the leases of keys the lessor does not know, until the context is done.
func (l *Lessor) runSweep(ctx context.Context) {
	for {
		select {
		case <-ctx.Done():
			return
		case <-l.sweep:
		}
		doomed, unconfirmed := l.takeSweep()
		// the storage is down: what is left is looked at again after the
		// grace period of its lease and at the reconcile
		if !l.deleteKeys(ctx, doomed) {
			continue
		}
		for _, id := range unconfirmed {
			if !l.confirmOrphans(ctx, id) {
				break
			}
		}
	}
}

// deleteLater leaves the keys of an ended lease, with the revision each was
// under the lease at, to the sweep.
func (l *Lessor) deleteLater(keys map[string]int64) {
	if len(keys) == 0 {
		return
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	maps.Copy(l.doomed, keys)
	l.wakeSweep()
}

// wakeSweep tells the sweep that it has work. The caller holds the lock.
func (l *Lessor) wakeSweep() {
	select {
	case l.sweep <- struct{}{}:
	default:
	}
}

// confirmLater leaves a lease that has keys and is not in the memory of the
// lessor to the sweep: it asks the storage whether the lease is there.
func (l *Lessor) confirmLater(ids ...int64) {
	if len(ids) == 0 {
		return
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	for _, id := range ids {
		l.unconfirmed[id] = struct{}{}
	}
	l.wakeSweep()
}

// takeSweep takes what waits for the sweep: the keys to delete, and the
// leases to ask the storage about, in the order of their numbers.
func (l *Lessor) takeSweep() (doomed map[string]int64, unconfirmed []int64) {
	l.mu.Lock()
	defer l.mu.Unlock()
	doomed = l.doomed
	l.doomed = map[string]int64{}
	unconfirmed = slices.Sorted(maps.Keys(l.unconfirmed))
	clear(l.unconfirmed)
	return doomed, unconfirmed
}
