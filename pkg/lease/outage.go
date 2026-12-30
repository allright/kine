package lease

import (
	"context"
	"errors"
	"time"

	"github.com/sirupsen/logrus"
)

// renewWindow is how long no lease is ended once the storage answers again
// after an outage: the holders could not renew them meanwhile. A client that
// lives renews within a second; a dead one keeps the others waiting for this
// long.
// etcd extends its leases the same way when the leader changes.
const renewWindow = 5 * time.Second

// maxWindows is how many times one lease is given the renewWindow since its
// last renewal. A storage that fails now and then would otherwise keep the
// lease of a dead client for as long as it goes on so; a client that lives
// has renewed by then.
const maxWindows = 3

// keyFailuresInRow is after how many failed deletes of keys in a row the
// lessor leaves the rest of them for later: one failure may be of one key,
// two in a row are of the storage.
const keyFailuresInRow = 2

// storageFailed takes note of a request the storage has failed, and says so
// in the log once for the whole time the storage is down. A request given
// up because its caller has stopped is no failure of the storage. The end of
// the watch is told in the log the same way, but is no outage: it keeps
// nobody from renewing a lease.
func (l *Lessor) storageFailed(ctx context.Context, err error) {
	if ctx.Err() != nil {
		return
	}
	l.mu.Lock()
	reported := !l.downSince.IsZero()
	if !reported {
		l.downSince = time.Now()
	}
	if !errors.Is(err, errWatchEnded) {
		l.down = true
	}
	l.mu.Unlock()
	if !reported {
		logrus.Warnf("The storage has failed a request of the lessor: leases are not ended and their keys are not deleted until it answers, it is asked again every %s: %v", retryInterval, err)
	}
}

// storageAnswered takes note of a request the storage has answered, and
// says so in the log when it was down before. The holders of the leases could
// not renew them meanwhile: no lease is ended in the renewWindow from now.
func (l *Lessor) storageAnswered() {
	l.mu.Lock()
	since := l.downSince
	l.downSince = time.Time{}
	if l.down {
		l.down = false
		l.heldUntil = time.Now().Add(renewWindow)
	}
	l.mu.Unlock()
	if !since.IsZero() {
		logrus.Infof("The storage answers the lessor again after %s", time.Since(since))
	}
}

// isDown tells whether the storage has failed a request of the lessor and
// has answered none since.
func (l *Lessor) isDown() bool {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.down
}

// hold puts the end of a lease, whose time is up soon after an outage, off
// to the end of the time for renewals. A lease whose time came in the outage
// is not held but asked about, see reprieve. A lease that was given the
// time maxWindows times is not held any more.
func (l *Lessor) hold(e expiring) (held bool) {
	l.mu.Lock()
	defer l.mu.Unlock()
	wait := time.Until(l.heldUntil)
	if e.missed || wait <= 0 {
		return false
	}
	known := l.leases[e.id]
	if known == nil || known.revision != e.revision {
		// gone or renewed since it was taken out of the queue
		return true
	}
	if known.windows >= maxWindows {
		return false
	}
	known.windows++
	l.schedule(e.id, known, wait)
	return true
}

// probe asks the storage for a key, only to see whether it answers. The
// expiry does so once a second in the last renewWindow before the time of a
// lease is up: an outage in that time keeps the holder of the lease from
// renewing it, and the lessor may have no other request under way that
// would fail. An earlier outage leaves the holder that much time anyway.
// The ends of leases wait for the probe, so a storage that is silent for as
// long as renewWindow counts as down.
func (l *Lessor) probe(ctx context.Context) {
	request, cancel := context.WithTimeout(ctx, renewWindow)
	defer cancel()
	if _, _, err := l.storage.Get(request, recordPrefix, 0, true); err != nil {
		l.storageFailed(ctx, err)
		return
	}
	l.storageAnswered()
}

// reprieve asks the storage, which was down when the lease was to be ended,
// for the record of the lease instead of deleting it. While the storage
// does not answer, the lease is asked about again after the retry interval.
// Once it answers, a lease that was renewed elsewhere has its whole time to
// live, and any other is ended only after the time for a renewal. Another
// outage before that end gives the time anew from its own end, maxWindows
// times at most: a lease nobody renews lives until renewWindow after the last
// of them, no longer, and is ended at once when it has had them all.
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
		wait := renewWindow
		if known.windows >= maxWindows {
			wait = 0
		}
		known.windows++
		l.schedule(e.id, known, wait)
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
