package lease

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/k3s-io/kine/pkg/server"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// lagging is a storage whose watch falls behind: from hold on it brings no
// event until release, the way the events of a kine wait while its poll of
// the database stands on a gap.
type lagging struct {
	server.Backend
	held     atomic.Bool
	released chan struct{}
}

func newLagging(storage server.Backend) *lagging {
	return &lagging{Backend: storage, released: make(chan struct{})}
}

func (s *lagging) hold()    { s.held.Store(true) }
func (s *lagging) release() { close(s.released) }

func (s *lagging) Watch(ctx context.Context, revision int64) server.WatchResult {
	result := s.Backend.Watch(ctx, revision)
	seen := make(chan server.EventBatch)
	events := result.Eventc
	go func() {
		defer close(seen)
		for batch := range events {
			if s.held.Load() {
				select {
				case <-s.released:
				case <-ctx.Done():
					return
				}
			}
			select {
			case seen <- batch:
			case <-ctx.Done():
				return
			}
		}
	}()
	result.Eventc = seen
	return result
}

// revokeInBackground starts a revoke and returns where its answer comes.
func revokeInBackground(ctx context.Context, lessor *Lessor, id int64) <-chan error {
	answer := make(chan error, 1)
	go func() { answer <- lessor.Revoke(ctx, id) }()
	return answer
}

// A key is written under a lease through another kine, and its event has
// not come to this kine yet when the lease is revoked through it. The
// revoke ends the lease at once, and answers only after the lessor has got
// the events up to the end of the lease and has deleted the key: who gets
// the answer finds no key of the lease.
func TestRevokeAnswersAfterKeysOfLateEventsAreDeleted(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx := t.Context()
		inner := newStorage(t)
		storage := newLagging(inner)
		lessor := New(storage)
		go lessor.Run(ctx)
		synctest.Wait()

		id := grant(ctx, t, lessor, 30)
		synctest.Wait()
		storage.hold()
		const key = "/locks/a"
		putUnder(ctx, t, inner, key, id)
		synctest.Wait()

		answer := revokeInBackground(ctx, lessor, id)
		synctest.Wait()
		wantKeys(ctx, t, inner, false, "while the revoke waits for the events", recordKey(id))
		select {
		case err := <-answer:
			t.Fatalf("revoke has answered %v before the lessor got the event of the key", err)
		default:
		}

		storage.release()
		synctest.Wait()
		select {
		case err := <-answer:
			if err != nil {
				t.Errorf("revoke: %v", err)
			}
		default:
			t.Fatal("revoke has not answered after the events have come")
		}
		wantKeys(ctx, t, inner, false, "when the revoke has answered", key)
	})
}

// The events do not come for longer than the caller of a revoke waits. The
// lease is ended all the same, and the caller is told what has happened:
// an error with the code of its deadline that says the lease is revoked. A
// second revoke finds no lease. The key the lessor has not seen is deleted
// when its event comes.
func TestRevokeGivenUpByCallerSaysLeaseIsRevoked(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx := t.Context()
		inner := newStorage(t)
		storage := newLagging(inner)
		lessor := New(storage)
		go lessor.Run(ctx)
		synctest.Wait()
		start := time.Now()

		id := grant(ctx, t, lessor, 30)
		synctest.Wait()
		storage.hold()
		const key = "/locks/a"
		putUnder(ctx, t, inner, key, id)
		synctest.Wait()

		caller, cancel := context.WithTimeout(ctx, 5*time.Second)
		defer cancel()
		answer := revokeInBackground(caller, lessor, id)
		sleepUntil(t, start, 5*time.Second-time.Millisecond)
		select {
		case err := <-answer:
			t.Fatalf("revoke has answered %v before the deadline of its caller", err)
		default:
		}
		sleepUntil(t, start, 5*time.Second+time.Millisecond)
		select {
		case err := <-answer:
			const want = "etcdserver: lease is revoked, but its keys are not all seen deleted yet: context deadline exceeded"
			if status.Code(err) != codes.DeadlineExceeded || status.Convert(err).Message() != want {
				t.Errorf("revoke: %v, want the code %s and the message %q", err, codes.DeadlineExceeded, want)
			}
		default:
			t.Fatal("revoke has not answered at the deadline of its caller")
		}
		wantKeys(ctx, t, inner, false, "after the revoke", recordKey(id))
		if err := lessor.Revoke(ctx, id); !errors.Is(err, server.ErrLeaseNotFound) {
			t.Errorf("second revoke: %v, want %v", err, server.ErrLeaseNotFound)
		}

		storage.release()
		synctest.Wait()
		wantKeys(ctx, t, inner, false, "after its event has come", key)
	})
}

// heldList is a storage whose lists do not answer until release, the way a
// kine that has just started has not read the keys yet. Its watch brings no
// event: nothing is written after the lists.
type heldList struct {
	server.Backend
	released chan struct{}
}

func (s *heldList) List(ctx context.Context, key, end string, limit, revision int64, keysOnly bool) (int64, []*server.KeyValue, error) {
	select {
	case <-s.released:
	case <-ctx.Done():
		return 0, nil, ctx.Err()
	}
	return s.Backend.List(ctx, key, end, limit, revision, keysOnly)
}

func (*heldList) Watch(context.Context, int64) server.WatchResult {
	return server.WatchResult{Eventc: make(chan server.EventBatch), Errorc: make(chan error)}
}

// A lease is revoked through a kine that has just started and has not read
// the keys of the storage yet. The revoke answers after that first read,
// with the key of the lease deleted; no event comes after the read, the
// revoke does not wait for one.
func TestRevokeWaitsForFirstReadOfKeys(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx := t.Context()
		inner := newStorage(t)
		id := grant(ctx, t, New(inner), 30)
		const key = "/locks/a"
		putUnder(ctx, t, inner, key, id)

		storage := &heldList{Backend: inner, released: make(chan struct{})}
		lessor := New(storage)
		go lessor.Run(ctx)
		synctest.Wait()

		answer := revokeInBackground(ctx, lessor, id)
		synctest.Wait()
		wantKeys(ctx, t, inner, false, "while the revoke waits for the read of the keys", recordKey(id))
		select {
		case err := <-answer:
			t.Fatalf("revoke has answered %v before the lessor has read the keys", err)
		default:
		}

		close(storage.released)
		synctest.Wait()
		select {
		case err := <-answer:
			if err != nil {
				t.Errorf("revoke: %v", err)
			}
		default:
			t.Fatal("revoke has not answered after the lessor has read the keys")
		}
		wantKeys(ctx, t, inner, false, "when the revoke has answered", key)
	})
}
