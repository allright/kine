package lease

import (
	"context"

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

// track takes note of an event of a key that is not the record of a lease.
// A key written under a lease the lessor does not know is not deleted for
// that: the lessor may have missed the lease, so it asks the storage.
func (l *Lessor) track(ctx context.Context, event *server.Event) {
	kv := event.KV
	l.mu.Lock()
	l.keys.put(kv.Key, kv.Lease, kv.ModRevision)
	_, known := l.leases[kv.Lease]
	l.mu.Unlock()
	if !known && !server.IsLegacyLease(kv.Lease) {
		l.confirmOrphans(ctx, kv.Lease)
	}
}

// confirmOrphans reads the record of a lease that is not in the memory of
// the lessor and has keys. The read is made after the keys were seen: a
// lease that is in the storage was only missed, it is taken with its whole
// time to live and its keys stay.
func (l *Lessor) confirmOrphans(ctx context.Context, id int64) {
	request, cancel := withDeadline(ctx)
	_, record, err := l.storage.Get(request, recordKey(id), 0, false)
	cancel()
	if err != nil {
		if ctx.Err() == nil {
			logrus.Warnf("Lease %d of a key was not read, its keys are left until the next reconcile: %v", id, err)
		}
		return
	}
	if record != nil {
		l.note(record)
	}
}
