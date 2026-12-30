package lease

import (
	"context"
	"errors"
	"math"
	"strings"
	"time"

	"github.com/k3s-io/kine/pkg/server"
	"github.com/sirupsen/logrus"
)

// held is a key under a lease, as it was last seen written. It is deleted
// only at this revision: a key written again since is not the key the lease
// has held.
type held struct {
	lease    int64
	revision int64
}

// followKeys keeps the keys under leases the same as in the storage, until
// the context is done. The storage has no list by lease.
func (l *Lessor) followKeys(ctx context.Context) {
	for {
		err := l.watchKeys(ctx)
		select {
		case <-ctx.Done():
			return
		case <-time.After(tickInterval):
			logrus.Debugf("The keys under leases are read again: %v", err)
		}
	}
}

// watchKeys reads the keys under leases and then the events of the
// storage, until the watch ends.
func (l *Lessor) watchKeys(ctx context.Context) error {
	revision, keys, err := l.listKeys(ctx)
	if err != nil {
		return err
	}
	l.mu.Lock()
	l.keys, l.dirty = keys, true
	l.advance(revision)
	l.mu.Unlock()

	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	watch := l.storage.Watch(ctx, revision+1)
	if watch.CompactRevision != 0 {
		return server.ErrCompacted
	}
	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case err := <-watch.Errorc:
			return err
		case batch, ok := <-watch.Eventc:
			if !ok {
				return errors.New("the watch was closed")
			}
			l.apply(batch.Events)
		}
	}
}

// listKeys returns the keys under leases, and the revision to watch after.
func (l *Lessor) listKeys(ctx context.Context) (int64, map[string]held, error) {
	// on a database shared by several kine a row below the revision of the
	// list may not be committed yet: no such row is below the settled one
	settled := int64(math.MaxInt64)
	if ordered, ok := l.storage.(server.RevisionWaiter); ok {
		var err error
		if settled, err = ordered.SettledRevision(ctx); err != nil {
			return 0, nil, err
		}
	}
	keys := map[string]held{}
	// all keys, the way the key expiry of kine asks for them
	revision, page, err := l.listPage(ctx, true, "", "", 0)
	for err == nil {
		for _, kv := range page {
			if !server.IsLegacyLease(kv.Lease) {
				keys[kv.Key] = held{lease: kv.Lease, revision: kv.ModRevision}
			}
		}
		if len(page) < listPageSize {
			break
		}
		_, page, err = l.listPage(ctx, true, page[len(page)-1].Key, "0", revision)
	}
	return min(revision, settled), keys, err
}

// apply takes note of the events: of the keys written under a lease.
func (l *Lessor) apply(events []*server.Event) {
	l.mu.Lock()
	defer l.mu.Unlock()
	for _, event := range events {
		kv := event.KV
		if kv == nil {
			continue
		}
		l.advance(kv.ModRevision)
		if strings.HasPrefix(kv.Key, recordPrefix) {
			l.dirty = true
		}
		if l.keys[kv.Key].revision >= kv.ModRevision {
			continue
		}
		if event.Delete || server.IsLegacyLease(kv.Lease) {
			delete(l.keys, kv.Key)
		} else {
			l.keys[kv.Key] = held{lease: kv.Lease, revision: kv.ModRevision}
		}
	}
}

// advance takes note that keys has every write up to the revision. The
// caller holds the lock.
func (l *Lessor) advance(revision int64) {
	if revision > l.applied {
		l.applied = revision
		close(l.changed)
		l.changed = make(chan struct{})
	}
}

// waitApplied returns when keys has every write up to the revision. A
// lessor that is not run gets no events and has nothing to wait for.
func (l *Lessor) waitApplied(ctx context.Context, revision int64) error {
	for {
		l.mu.Lock()
		reached, changed := !l.running || l.applied >= revision, l.changed
		l.mu.Unlock()
		if reached {
			return nil
		}
		select {
		case <-changed:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
}

// keysToCheck returns the keys seen under leases by now. Idle says that
// there is nothing to ask the storage about: no lease, no key, and no event
// of a lease since the last list.
func (l *Lessor) keysToCheck() (keys map[string]held, idle bool) {
	l.mu.Lock()
	defer l.mu.Unlock()
	idle = !l.dirty && len(l.leases) == 0 && len(l.keys) == 0
	l.dirty = false
	keys = make(map[string]held, len(l.keys))
	for key, k := range l.keys {
		keys[key] = k
	}
	return keys, idle
}

// orphans returns those of the keys whose lease is not there, with the
// revision of each.
func (l *Lessor) orphans(keys map[string]held) map[string]int64 {
	l.mu.Lock()
	defer l.mu.Unlock()
	orphans := map[string]int64{}
	for key, k := range keys {
		if _, live := l.leases[k.lease]; !live {
			orphans[key] = k.revision
		}
	}
	return orphans
}

// keysOf returns the keys seen under the lease, with the revision of each.
func (l *Lessor) keysOf(id int64) map[string]int64 {
	l.mu.Lock()
	defer l.mu.Unlock()
	keys := map[string]int64{}
	for key, k := range l.keys {
		if k.lease == id {
			keys[key] = k.revision
		}
	}
	return keys
}

// deleteKeys deletes the keys of an ended lease, each at the revision it
// was under the lease at, until the time when one is given. A key stays in
// keys until the event of its delete comes.
func (l *Lessor) deleteKeys(ctx context.Context, keys map[string]int64, until time.Time) error {
	for key, revision := range keys {
		if !until.IsZero() && time.Now().After(until) {
			return nil
		}
		if err := l.deleteKey(ctx, key, revision); err != nil {
			return err
		}
	}
	return nil
}

func (l *Lessor) deleteKey(ctx context.Context, key string, revision int64) error {
	for range writeAttempts {
		_, current, deleted, err := l.delete(ctx, key, revision)
		if err != nil {
			return err
		}
		// a key written again since is not a key of the lease any more
		if deleted || current == nil || current.ModRevision != revision {
			return nil
		}
	}
	return errOvertaken
}
