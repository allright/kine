package lease

import (
	"container/heap"
	"context"
	"time"

	"github.com/k3s-io/kine/pkg/server"
	"github.com/sirupsen/logrus"
)

// retryInterval is how long the lessor waits after an error of the storage
// before it asks again.
const retryInterval = time.Second

// renewWindow is how long a lease, whose time came while the storage was
// down, is left for a renewal once the storage answers again: its holder
// could not renew it during the outage either. A client that lives renews
// within a second; a dead one keeps the others waiting for this long.
// etcd extends its leases the same way when the leader changes.
const renewWindow = 5 * time.Second

// requestTimeout is how long the lessor waits for the answer of the storage
// to one request. A storage that does not answer at all must not stop the
// lessor: the request is given up and sent again.
const requestTimeout = 10 * time.Second

// withDeadline returns the context of one request to the storage.
func withDeadline(ctx context.Context) (context.Context, context.CancelFunc) {
	return context.WithTimeout(ctx, requestTimeout)
}

// The grace period is how much longer than its time to live a lessor leaves
// a lease that another lessor has granted: the granter ends it first, the
// others only when the granter does not. It is a tenth of the time to live
// and not less than minGrace, and up to maxJitter on top.
const (
	graceShare = 10
	minGrace   = 2 * time.Second
	maxJitter  = time.Second
)

// lease is what the lessor remembers of a lease it has seen in the storage.
type lease struct {
	// ttl is the time to live, in seconds.
	ttl int64
	// revision is the revision of the record at the last renewal the lessor
	// has seen. The lessor deletes the record only at this revision.
	revision int64
	// deadline is when the lessor tries to end the lease.
	deadline time.Time
	// missed says that the storage was down when the lessor tried.
	missed bool
}

// due is a time at which a lease has to be looked at. A renewal leaves the
// earlier entry of the lease in the queue: an entry counts only while its
// time is the deadline of the lease.
type due struct {
	at time.Time
	id int64
}

// dueQueue is a heap of entries, the earliest first.
type dueQueue []due

func (q dueQueue) Len() int           { return len(q) }
func (q dueQueue) Less(i, j int) bool { return q[i].at.Before(q[j].at) }
func (q dueQueue) Swap(i, j int)      { q[i], q[j] = q[j], q[i] }
func (q *dueQueue) Push(entry any)    { *q = append(*q, entry.(due)) }
func (q *dueQueue) Pop() any {
	old := *q
	last := len(old) - 1
	entry := old[last]
	*q = old[:last]
	return entry
}

// expiring is a lease whose time is up, with the revision it is to be
// deleted at; or a lease ended elsewhere whose keys are to be looked at.
type expiring struct {
	id       int64
	revision int64
	orphaned bool
	// missed: the storage was down at an earlier try, see renewWindow.
	missed bool
}

// observe takes note of a write of the record of the lease, a grant or a
// renewal, at the revision. The time to live starts anew from now: the
// lessor counts from the moment it learns of a renewal itself, so a renewal
// it learns of late only makes the lease live longer. A write it knows
// already, an older one, or one from before an end of the lease it has seen,
// changes nothing.
func (l *Lessor) observe(id, ttl, revision int64) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if known := l.leases[id]; known != nil && known.revision >= revision {
		return
	}
	if l.ended[id] > revision {
		// the record was deleted since: the write is of a lease that has ended
		return
	}
	l.schedule(id, &lease{ttl: ttl, revision: revision}, l.lifetime(id, ttl))
}

// own takes note of a lease this lessor has just granted.
func (l *Lessor) own(id, ttl, revision int64) {
	l.mu.Lock()
	l.granted[id] = struct{}{}
	l.mu.Unlock()
	// the event of the grant may have come first, and set the longer time
	l.restart(id, ttl, revision)
}

// lifetime returns how long after a renewal the lessor ends the lease. The
// caller holds the lock.
func (l *Lessor) lifetime(id, ttl int64) time.Duration {
	lifetime := time.Duration(ttl) * time.Second
	if _, own := l.granted[id]; own {
		return lifetime
	}
	return lifetime + max(lifetime/graceShare, minGrace) + l.jitter
}

// schedule remembers the lease and has it looked at after the wait. The
// caller holds the lock.
func (l *Lessor) schedule(id int64, known *lease, wait time.Duration) {
	known.deadline = time.Now().Add(wait)
	l.leases[id] = known
	l.enqueue(due{at: known.deadline, id: id})
}

// forget drops the lease whose record was deleted at the revision, unless
// the lessor has seen a later write of it.
func (l *Lessor) forget(id, revision int64) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if known := l.leases[id]; known != nil && known.revision <= revision {
		delete(l.leases, id)
		delete(l.granted, id)
	}
}

// gone drops the lease whose record was deleted at the revision, and
// remembers the delete until the second reconcile from now, and for no more
// than maxEnded leases: a record of the lease read before the delete may still
// be on its way to the lessor.
func (l *Lessor) gone(id, revision int64) {
	l.forget(id, revision)
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.ended[id] >= revision {
		return
	}
	if len(l.ended) >= maxEnded {
		// so many ends in two minutes: the earlier ones are let go, a late
		// record of one of them is dropped by the next reconcile
		clear(l.ended)
	}
	l.ended[id] = revision
}

// endedSince tells whether the lessor has seen the record of the lease
// deleted after the revision: a record at the revision is not there any
// more.
func (l *Lessor) endedSince(id, revision int64) bool {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.ended[id] > revision
}

// runExpiry ends the leases whose time is up, until the context is done.
func (l *Lessor) runExpiry(ctx context.Context) {
	for {
		expired, wait, queued := l.takeDue()
		for i, e := range expired {
			if e.orphaned {
				l.confirmLater(e.id)
				continue
			}
			if !l.end(ctx, e) {
				// the storage is down: the others do not ask it as well
				l.putOff(expired[i+1:])
				break
			}
		}
		if len(expired) > 0 {
			// ending them took time: look at the queue again
			continue
		}
		var timer <-chan time.Time
		if queued {
			timer = time.After(wait)
		}
		select {
		case <-ctx.Done():
			return
		case <-l.wake:
		case <-timer:
		}
	}
}

// takeDue takes the leases whose time is up out of the queue. With none of
// them it returns how long to wait for the first one, when there is one.
func (l *Lessor) takeDue() (expired []expiring, wait time.Duration, queued bool) {
	l.mu.Lock()
	defer l.mu.Unlock()
	now := time.Now()
	for len(l.queue) > 0 {
		next := l.queue[0]
		entry, counts := l.dueEntry(next)
		if !counts {
			// the lease is gone or was renewed after this entry
			heap.Pop(&l.queue)
			continue
		}
		if next.at.After(now) {
			return expired, next.at.Sub(now), true
		}
		heap.Pop(&l.queue)
		delete(l.orphaned, next.id)
		expired = append(expired, entry)
	}
	return expired, 0, false
}

// dueEntry tells what an entry of the queue stands for: a lease whose
// deadline it is, or the keys of a lease ended elsewhere. An entry that
// stands for neither does not count. The caller holds the lock.
func (l *Lessor) dueEntry(entry due) (e expiring, counts bool) {
	if known := l.leases[entry.id]; known != nil && known.deadline.Equal(entry.at) {
		return expiring{id: entry.id, revision: known.revision, missed: known.missed}, true
	}
	if at, orphaned := l.orphaned[entry.id]; orphaned && at.Equal(entry.at) {
		return expiring{id: entry.id, orphaned: true}, true
	}
	return expiring{}, false
}

// orphan has the keys of a lease, whose record was deleted by another kine,
// looked at after the grace period: the kine that has ended the lease
// deletes its keys first, the others only when it does not.
func (l *Lessor) orphan(id int64) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if len(l.keys.byLease[id]) == 0 {
		return
	}
	at := time.Now().Add(minGrace + l.jitter)
	l.orphaned[id] = at
	l.enqueue(due{at: at, id: id})
}

// enqueue puts the entry into the queue and tells the expiry. The caller
// holds the lock.
func (l *Lessor) enqueue(entry due) {
	heap.Push(&l.queue, entry)
	select {
	case l.wake <- struct{}{}:
	default:
	}
}

// end deletes the record of the lease on the condition that it is still at
// the revision the lessor has seen. A renewal the lessor has not seen, late
// or lost on its way, has moved the record on: the delete does not go
// through and the lease gets its whole time to live again. A delete refused
// with the record still at that revision is tried again: nobody has renewed
// the lease. A lease the storage was down for is not ended but asked
// about, see reprieve. It tells whether the storage has answered.
func (l *Lessor) end(ctx context.Context, e expiring) (answered bool) {
	if e.missed {
		return l.reprieve(ctx, e)
	}
	request, cancel := withDeadline(ctx)
	revision, record, ended, err := l.storage.Delete(request, recordKey(e.id), e.revision)
	cancel()
	if err != nil {
		l.storageFailed(ctx, err)
		l.miss(e)
		return false
	}
	l.storageAnswered()
	if ended || record == nil {
		// no record: the lease was ended, maybe by a delete of this lessor
		// whose answer was lost
		l.gone(e.id, revision)
		// right after the lease, and not here: the next lease does not wait
		l.deleteLater(l.keysOf(e.id))
		return true
	}
	if record.ModRevision == e.revision {
		// nobody has renewed the lease: the storage has not done the delete
		logrus.Warnf("Lease %d was not ended though its record is at the revision %d the delete asked for, next try in %s", e.id, e.revision, retryInterval)
		l.retry(e)
		return true
	}
	l.renewed(e.id, record)
	return true
}

// renewed gives the lease, whose record was found at another revision than
// the lessor knew, its whole time to live from now.
func (l *Lessor) renewed(id int64, record *server.KeyValue) {
	ttl, err := recordTTL(record)
	if err != nil {
		l.reportBroken(id, record.ModRevision, err)
		l.forget(id, record.ModRevision)
		return
	}
	l.restart(id, ttl, record.ModRevision)
}

// reprieve asks the storage, which was down when the lease was to be ended,
// for the record of the lease instead of deleting it. While the storage
// does not answer, the lease is asked about again after the retry interval.
// Once it answers, a lease that was renewed elsewhere has its whole time to
// live, and any other is ended only after the time for a renewal. An
// outage after that time gives it once more, an outage within it does not:
// a lease nobody renews lives for each outage and that time, no longer.
func (l *Lessor) reprieve(ctx context.Context, e expiring) (answered bool) {
	request, cancel := withDeadline(ctx)
	revision, record, err := l.storage.Get(request, recordKey(e.id), 0, false)
	cancel()
	if err != nil {
		l.storageFailed(ctx, err)
		l.miss(e)
		return false
	}
	l.storageAnswered()
	if record == nil {
		// ended, maybe by the delete of this lessor whose answer was lost
		l.gone(e.id, revision)
		l.deleteLater(l.keysOf(e.id))
		return true
	}
	if record.ModRevision != e.revision {
		l.renewed(e.id, record)
		return true
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	if known := l.leases[e.id]; known != nil && known.revision == e.revision {
		known.missed = false
		l.schedule(e.id, known, renewWindow)
	}
	return true
}

// putOff has the leases, whose time is up while the storage is down, looked
// at again after the retry interval, all at one time and without a request
// for each.
func (l *Lessor) putOff(expired []expiring) {
	for _, e := range expired {
		if e.orphaned {
			l.confirmLater(e.id)
			continue
		}
		l.miss(e)
	}
}

// miss has the lease, which could not be ended because the storage is
// down, asked about after the retry interval, unless a renewal was seen
// meanwhile.
func (l *Lessor) miss(e expiring) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if known := l.leases[e.id]; known != nil && known.revision == e.revision {
		known.missed = true
		l.schedule(e.id, known, retryInterval)
	}
}

// retry has the lease looked at again after the retry interval, unless a
// renewal was seen meanwhile.
func (l *Lessor) retry(e expiring) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if known := l.leases[e.id]; known != nil && known.revision == e.revision {
		l.schedule(e.id, known, retryInterval)
	}
}

// restart gives the lease, whose record was found at the revision instead
// of deleted, its time to live from now. Other than observe it does so at a
// revision the lessor knows already too: the lease is out of the queue.
func (l *Lessor) restart(id, ttl, revision int64) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if known := l.leases[id]; known != nil && known.revision > revision {
		return
	}
	if l.ended[id] > revision {
		return
	}
	l.schedule(id, &lease{ttl: ttl, revision: revision}, l.lifetime(id, ttl))
}
