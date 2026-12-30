package lease

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/k3s-io/kine/pkg/server"
	"github.com/sirupsen/logrus"
)

// listPageSize is how many records of leases are read from the storage in
// one request.
const listPageSize = 1000

// reconcileInterval is how often the lessor compares what it knows with the
// leases in the storage: an event it did not get is made up for by then.
const reconcileInterval = time.Minute

// errWatchEnded marks the end of the watch: the leases are read again, but
// the storage has failed no request.
var errWatchEnded = errors.New("the watch of the storage has ended")

// errWatchClosed is why the lessor reads the leases again after the storage
// has closed the watch.
var errWatchClosed = errors.New("it was closed")

// runFeed keeps what the lessor knows of the leases the same as what is in
// the storage, until the context is done. Nothing but the context ends it:
// after an error of the storage, a compaction or the end of the watch it
// reads the leases again.
func (l *Lessor) runFeed(ctx context.Context) {
	for {
		err := l.follow(ctx)
		if ctx.Err() != nil {
			return
		}
		l.storageFailed(ctx, fmt.Errorf("the feed of the leases has stopped, the leases are read again: %w", err))
		select {
		case <-ctx.Done():
			return
		case <-time.After(retryInterval):
		}
	}
}

// follow reads the keys under leases and the leases of the storage and then
// the events of it, and the leases again every reconcile interval, until
// one of them fails.
func (l *Lessor) follow(ctx context.Context) error {
	// the keys first: a lease granted, and a key written under it, between
	// the two reads is then a lease the lessor knows with a key the watch
	// brings, and not a key of a lease the lessor does not know
	keysRevision, err := l.readKeys(ctx)
	if err != nil {
		return err
	}
	revision, err := l.readAll(ctx)
	if err != nil {
		return err
	}
	revision = min(revision, keysRevision)
	l.confirmAllOrphans()
	// the lists have every key and lease written up to the revision
	l.advance(revision)

	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	watch := l.storage.Watch(ctx, revision+1)
	if watch.CompactRevision != 0 {
		return watchEnded(server.ErrCompacted)
	}
	reconcile := time.NewTicker(reconcileInterval)
	defer reconcile.Stop()
	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-reconcile.C:
			if _, err := l.readAll(ctx); err != nil {
				return err
			}
			l.confirmAllOrphans()
		case err := <-watch.Errorc:
			return watchEnded(err)
		case batch, ok := <-watch.Eventc:
			if !ok {
				return watchEnded(errWatchClosed)
			}
			for _, event := range batch.Events {
				l.apply(event)
			}
			l.advance(lastRevision(batch))
		}
	}
}

// watchEnded returns the error of a watch that has ended for the cause.
func watchEnded(cause error) error {
	return fmt.Errorf("%w: %w", errWatchEnded, cause)
}

// readAll makes what the lessor knows the same as the leases in the
// storage, and returns the revision up to which it has them all: the watch
// goes on from the next one.
//
// On a storage shared by several kine a row gets its revision before it is
// committed, so a list at the revision M may lack a row below M that shows
// up later. No such row is below the settled revision S, and S is taken
// before the list. So the list has every lease written up to S, and the
// watch from S+1 brings every write after S: none is lost in between. The
// writes from S+1 to M come twice, by the list and by the watch; a write the
// lessor knows changes nothing.
func (l *Lessor) readAll(ctx context.Context) (int64, error) {
	settled, isSettled, err := l.settledRevision(ctx)
	if err != nil {
		return 0, err
	}
	revision, records, err := l.list(ctx)
	if err != nil {
		return 0, err
	}
	l.storageAnswered()
	if isSettled {
		revision = min(revision, settled)
	}
	listed := make(map[int64]struct{}, len(records))
	for _, record := range records {
		if id, ok := l.note(record); ok {
			listed[id] = struct{}{}
		}
	}
	l.forgetMissing(listed, revision)
	return revision, nil
}

// settledRevision returns the settled revision of a storage that has one.
// A storage without it shows every row as soon as the row has its revision.
func (l *Lessor) settledRevision(ctx context.Context) (settled int64, ok bool, err error) {
	waiter, ok := l.storage.(server.RevisionWaiter)
	if !ok {
		return 0, false, nil
	}
	request, cancel := withDeadline(ctx)
	defer cancel()
	settled, err = waiter.SettledRevision(request)
	return settled, true, err
}

// forgetMissing drops the leases that were not in the list of the storage.
// A lease the lessor has seen written after the revision, up to which the
// list is sure to have everything, stays.
func (l *Lessor) forgetMissing(listed map[int64]struct{}, revision int64) {
	l.mu.Lock()
	defer l.mu.Unlock()
	for id, known := range l.leases {
		if _, there := listed[id]; !there && known.revision <= revision {
			delete(l.leases, id)
			delete(l.granted, id)
		}
	}
	for id, ended := range l.ended {
		// ended before the reconcile before this one: a read made before
		// that delete has been answered since
		if ended <= l.reconciled {
			delete(l.ended, id)
		}
	}
	l.reconciled = revision
	for id := range l.broken {
		if _, there := listed[id]; !there {
			delete(l.broken, id)
		}
	}
}

// reportBroken logs a record of a lease that holds no time to live, once
// for the write of the record at the revision. Such a lease is not ended by
// the lessor: there is no telling when.
func (l *Lessor) reportBroken(id, revision int64, err error) {
	l.mu.Lock()
	reported := l.broken[id] == revision
	l.broken[id] = revision
	l.mu.Unlock()
	if !reported {
		logrus.Errorf("Lease %d is not kept: %v", id, err)
	}
}

// list returns the records of all leases at one revision, and the revision.
// It asks for them page by page: a storage is free to return less than all
// keys of a range.
func (l *Lessor) list(ctx context.Context) (int64, []*server.KeyValue, error) {
	revision, page, err := l.listPage(ctx, recordPrefix, 0)
	records := page
	for err == nil && len(page) >= listPageSize {
		after := page[len(page)-1].Key + "\x00"
		_, page, err = l.listPage(ctx, after, revision)
		records = append(records, page...)
	}
	return revision, records, err
}

// listPage returns the records of leases from the key on, as many as one
// request brings.
func (l *Lessor) listPage(ctx context.Context, from string, revision int64) (int64, []*server.KeyValue, error) {
	request, cancel := withDeadline(ctx)
	defer cancel()
	return l.storage.List(request, from, recordEnd, listPageSize, revision, false)
}

// apply takes note of an event of the storage: of the record of a lease,
// or of a key that may be under a lease.
func (l *Lessor) apply(event *server.Event) {
	if event.KV == nil {
		return
	}
	id, ok := recordID(event.KV.Key)
	if !ok {
		l.track(event)
		return
	}
	if event.Delete {
		l.gone(id, event.KV.ModRevision)
		l.orphan(id)
		return
	}
	l.note(event.KV)
}

// note takes note of a record of a lease as it is in the storage, and
// returns the number of the lease; a key of something else is not ok.
func (l *Lessor) note(record *server.KeyValue) (id int64, ok bool) {
	id, ok = recordID(record.Key)
	if !ok {
		return 0, false
	}
	ttl, err := recordTTL(record)
	if err != nil {
		l.reportBroken(id, record.ModRevision, err)
		return id, true
	}
	l.observe(id, ttl, record.ModRevision)
	return id, true
}

// revisionWait is a caller that waits until the lessor has taken note of
// the writes up to the revision.
type revisionWait struct {
	revision int64
	reached  chan struct{}
}

// lastRevision returns the revision of the last event of the batch, 0 for a
// batch without events.
func lastRevision(batch server.EventBatch) int64 {
	if len(batch.Events) == 0 {
		return 0
	}
	last := batch.Events[len(batch.Events)-1]
	if last == nil || last.KV == nil {
		return 0
	}
	return last.KV.ModRevision
}

// advance takes note that the lessor has every write up to the revision,
// and lets go the callers that have waited for it.
func (l *Lessor) advance(revision int64) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if revision <= l.applied {
		return
	}
	l.applied = revision
	waiting := l.waits[:0]
	for _, wait := range l.waits {
		if wait.revision <= revision {
			close(wait.reached)
			continue
		}
		waiting = append(waiting, wait)
	}
	clear(l.waits[len(waiting):])
	l.waits = waiting
}

// waitApplied returns when the lessor has taken note of the writes up to
// the revision: of every key written under a lease before the lease was
// ended at that revision. A lessor that is not run gets no events and has
// nothing to wait for. The only error is the one of the context.
func (l *Lessor) waitApplied(ctx context.Context, revision int64) error {
	l.mu.Lock()
	if !l.following || l.applied >= revision {
		l.mu.Unlock()
		return nil
	}
	wait := revisionWait{revision: revision, reached: make(chan struct{})}
	l.waits = append(l.waits, wait)
	l.mu.Unlock()
	select {
	case <-wait.reached:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}
