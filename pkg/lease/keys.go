package lease

import (
	"context"
	"maps"
	"slices"
	"time"

	"github.com/k3s-io/kine/pkg/server"
	"github.com/sirupsen/logrus"
)

// held is a key under a lease, as the lessor has seen it written last.
type held struct {
	lease int64
	// revision is the revision of that write. The lessor deletes the key
	// only at this revision: a key written again since is not the key the
	// lease has held.
	revision int64
}

// keyIndex is which keys are under which lease, by the writes the lessor
// has seen. Only leases kept by a lessor are in it: a number of the old
// kind is the time to live of its key and no lease.
type keyIndex struct {
	holders map[string]held
	byLease map[int64]map[string]int64
}

func newKeyIndex() keyIndex {
	return keyIndex{holders: map[string]held{}, byLease: map[int64]map[string]int64{}}
}

// put takes note of a write of the key under the lease number at the
// revision. A write the index knows already, or an older one, changes
// nothing.
func (k keyIndex) put(key string, lease, revision int64) {
	if known, ok := k.holders[key]; ok && known.revision >= revision {
		return
	}
	k.remove(key)
	if server.IsLegacyLease(lease) {
		return
	}
	k.holders[key] = held{lease: lease, revision: revision}
	if k.byLease[lease] == nil {
		k.byLease[lease] = map[string]int64{}
	}
	k.byLease[lease][key] = revision
}

// remove drops the key.
func (k keyIndex) remove(key string) {
	known, ok := k.holders[key]
	if !ok {
		return
	}
	delete(k.holders, key)
	delete(k.byLease[known.lease], key)
	if len(k.byLease[known.lease]) == 0 {
		delete(k.byLease, known.lease)
	}
}

// reset makes the index the same as the keys listed from the storage. A key
// the index has seen written after the revision, up to which the list is
// sure to have everything, stays.
func (k keyIndex) reset(listed []*server.KeyValue, revision int64) {
	for key, known := range k.holders {
		if known.revision <= revision {
			k.remove(key)
		}
	}
	for _, kv := range listed {
		k.put(kv.Key, kv.Lease, kv.ModRevision)
	}
}

// scanTimeout is how long the lessor waits for one page of the list of all
// keys: a storage may answer it with all its keys at once.
const scanTimeout = time.Minute

// readKeys makes the keys the lessor knows under leases the same as in the
// storage, and returns the revision up to which it has them all; see
// readAll for why that is not the revision of the list.
func (l *Lessor) readKeys(ctx context.Context) (int64, error) {
	settled, isSettled, err := l.settledRevision(ctx)
	if err != nil {
		return 0, err
	}
	revision, keys, err := l.listKeys(ctx)
	if err != nil {
		return 0, err
	}
	if isSettled {
		revision = min(revision, settled)
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	l.keys.reset(keys, revision)
	return revision, nil
}

// listKeys returns the keys that are under a lease at one revision, and the
// revision. It asks for all keys the way the key expiry of kine does, and
// keeps the ones under a lease: the storage has no list by lease.
func (l *Lessor) listKeys(ctx context.Context) (int64, []*server.KeyValue, error) {
	revision, page, err := l.listKeysPage(ctx, "", "", 0)
	keys := underLease(page)
	for err == nil && len(page) >= listPageSize {
		// from the last key on: it comes once more and changes nothing
		_, page, err = l.listKeysPage(ctx, page[len(page)-1].Key, "0", revision)
		keys = append(keys, underLease(page)...)
	}
	return revision, keys, err
}

func (l *Lessor) listKeysPage(ctx context.Context, from, end string, revision int64) (int64, []*server.KeyValue, error) {
	request, cancel := context.WithTimeout(ctx, scanTimeout)
	defer cancel()
	return l.storage.List(request, from, end, listPageSize, revision, true)
}

// underLease returns the keys of the page that are under a lease kept by a
// lessor.
func underLease(page []*server.KeyValue) []*server.KeyValue {
	var keys []*server.KeyValue
	for _, kv := range page {
		if !server.IsLegacyLease(kv.Lease) {
			keys = append(keys, kv)
		}
	}
	return keys
}

// track takes note of an event of a key that is not the record of a lease.
// A key written under a lease the lessor does not know is not deleted for
// that: the lessor may have missed the lease, so it asks the storage.
func (l *Lessor) track(event *server.Event) {
	kv := event.KV
	if event.Delete {
		l.release(kv.Key, kv.ModRevision)
		return
	}
	l.mu.Lock()
	l.keys.put(kv.Key, kv.Lease, kv.ModRevision)
	_, known := l.leases[kv.Lease]
	l.mu.Unlock()
	if !known && !server.IsLegacyLease(kv.Lease) {
		// not here: the read and the deletes would hold up the events
		l.confirmLater(kv.Lease)
	}
}

// confirmOrphans reads the record of a lease that is not in the memory of
// the lessor and has keys. The read is made after the keys were seen: a
// lease that is in the storage was only missed, it is taken with its whole
// time to live and its keys stay. With no record, or with a record the
// lessor has seen deleted since, the lease has ended, and the keys seen
// before the read are deleted. A failed read leaves them. It tells whether
// the storage has answered.
func (l *Lessor) confirmOrphans(ctx context.Context, id int64) (answered bool) {
	keys := l.keysOf(id)
	if len(keys) == 0 {
		return true
	}
	request, cancel := withDeadline(ctx)
	_, record, err := l.storage.Get(request, recordKey(id), 0, false)
	cancel()
	if err != nil {
		l.storageFailed(ctx, err)
		return false
	}
	l.storageAnswered()
	if record != nil && !l.endedSince(id, record.ModRevision) {
		l.note(record)
		return true
	}
	// no record, or one the lessor has seen deleted after the read
	return l.deleteKeys(ctx, keys)
}

// confirmAllOrphans has the storage asked about every lease that has keys
// and is not in the memory of the lessor: a lease the lessor has dropped,
// could not read, or whose keys it could not delete.
func (l *Lessor) confirmAllOrphans() {
	l.confirmLater(l.unknownLeasesOfKeys()...)
}

// unknownLeasesOfKeys returns the leases that have keys and are not in the
// memory of the lessor.
func (l *Lessor) unknownLeasesOfKeys() []int64 {
	l.mu.Lock()
	defer l.mu.Unlock()
	var unknown []int64
	for id := range l.keys.byLease {
		if _, known := l.leases[id]; !known {
			unknown = append(unknown, id)
		}
	}
	slices.Sort(unknown)
	return unknown
}

// keysOf returns the keys the lessor has seen under the lease, with the
// revision each was written at.
func (l *Lessor) keysOf(id int64) map[string]int64 {
	l.mu.Lock()
	defer l.mu.Unlock()
	return maps.Clone(l.keys.byLease[id])
}

// deleteKeys deletes the keys of a lease that has ended, each on the
// condition that it is still at the revision it was under the lease at: a
// key written again since, under another lease or under none, stays. A key
// the storage did not delete stays in the memory: it is tried again when
// the lessor looks at what is left of the lease, after the grace period and
// at every reconcile. After keyFailuresInRow failures in a row the storage
// is down: the rest of the keys is left the same way, and the answer is
// false.
func (l *Lessor) deleteKeys(ctx context.Context, keys map[string]int64) (answered bool) {
	failures := 0
	for _, key := range slices.Sorted(maps.Keys(keys)) {
		revision := keys[key]
		request, cancel := withDeadline(ctx)
		_, current, deleted, err := l.storage.Delete(request, key, revision)
		cancel()
		if err != nil {
			l.storageFailed(ctx, err)
			failures++
			if failures == keyFailuresInRow {
				return false
			}
			continue
		}
		failures = 0
		l.storageAnswered()
		if !deleted && current != nil && current.ModRevision == revision {
			logrus.Warnf("Key %s of an ended lease was not deleted though it is at the revision %d the delete asked for, it is tried again", key, revision)
			continue
		}
		l.release(key, revision)
	}
	return true
}

// release drops the key the lease has held at the revision, unless the
// lessor has seen a later write of it.
func (l *Lessor) release(key string, revision int64) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if known, ok := l.keys.holders[key]; ok && known.revision <= revision {
		l.keys.remove(key)
	}
}
