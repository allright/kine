package lease

import (
	"context"
	"maps"
)

// runSweep deletes the keys of the ended leases, until the context is done.
func (l *Lessor) runSweep(ctx context.Context) {
	for {
		select {
		case <-ctx.Done():
			return
		case <-l.sweep:
		}
		l.deleteKeys(ctx, l.takeDoomed())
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

// takeDoomed takes the keys that wait for the sweep.
func (l *Lessor) takeDoomed() map[string]int64 {
	l.mu.Lock()
	defer l.mu.Unlock()
	doomed := l.doomed
	l.doomed = map[string]int64{}
	return doomed
}
