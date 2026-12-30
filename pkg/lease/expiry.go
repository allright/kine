package lease

import (
	"context"
	"time"

	"github.com/k3s-io/kine/pkg/server"
	"github.com/sirupsen/logrus"
)

const (
	// tickInterval is how often the leases are read from the storage.
	tickInterval = time.Second
	// requestTimeout bounds one tick: a storage that does not answer counts
	// as down.
	requestTimeout = 10 * time.Second
	// renewWindow is how long no lease is ended once the storage answers
	// again: the holders could not renew meanwhile. etcd extends its leases
	// the same way when the leader changes.
	renewWindow  = 5 * time.Second
	listPageSize = 1000
)

// lease is a record as the lessor has listed it.
type lease struct {
	// revision of the record; a renewal changes it.
	revision int64
	// deadline is the time to live after the lessor first saw the revision:
	// a renewal learned of late only makes the lease live longer.
	deadline time.Time
}

// tick reads the leases, ends the ones whose time is up, and deletes the
// keys of the leases that are gone.
func (l *Lessor) tick(ctx context.Context) error {
	// before the list: the lease of a key seen by now was granted before the
	// list, so a list without it says that the lease has ended
	keys, idle := l.keysToCheck()
	if idle {
		return nil
	}
	records, err := l.list(ctx)
	if err != nil {
		return err
	}
	for id, revision := range l.note(records, time.Now()) {
		// at the revision listed: a renewal made since keeps the lease
		_, record, ended, err := l.storage.Delete(ctx, recordKey(id), revision)
		if err != nil {
			return err
		}
		if ended || record == nil {
			l.mu.Lock()
			delete(l.leases, id)
			l.mu.Unlock()
		}
	}
	return l.deleteKeys(ctx, l.orphans(keys))
}

// list returns the records of all leases, page by page.
func (l *Lessor) list(ctx context.Context) ([]*server.KeyValue, error) {
	revision, page, err := l.storage.List(ctx, recordPrefix, recordEnd, listPageSize, 0, false)
	records := page
	for err == nil && len(page) >= listPageSize {
		_, page, err = l.storage.List(ctx, page[len(page)-1].Key+"\x00", recordEnd, listPageSize, revision, false)
		records = append(records, page...)
	}
	return records, err
}

// note replaces the leases by the listed ones and returns those whose time
// is up, with the revision of each.
func (l *Lessor) note(records []*server.KeyValue, now time.Time) map[int64]int64 {
	l.mu.Lock()
	defer l.mu.Unlock()
	var held time.Time
	if l.down {
		l.down = false
		held = now.Add(renewWindow)
		logrus.Infof("The storage answers again, leases are ended from %s on", held.Format(time.TimeOnly))
	}
	listed := make(map[int64]lease, len(records))
	due := map[int64]int64{}
	for _, record := range records {
		id, ok := recordID(record.Key)
		if !ok {
			continue
		}
		known, seen := l.leases[id]
		if !seen || known.revision != record.ModRevision {
			known = lease{revision: record.ModRevision}
			// a record without a time to live is never ended
			if ttl, err := recordTTL(record); err == nil {
				known.deadline = now.Add(time.Duration(ttl) * time.Second)
			}
		}
		if !known.deadline.IsZero() && known.deadline.Before(held) {
			known.deadline = held
		}
		listed[id] = known
		if !known.deadline.IsZero() && !known.deadline.After(now) {
			due[id] = known.revision
		}
	}
	l.leases = listed
	return due
}
