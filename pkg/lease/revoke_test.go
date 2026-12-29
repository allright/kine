package lease

import (
	"context"
	"sync/atomic"
	"testing"
	"testing/synctest"

	"github.com/k3s-io/kine/pkg/server"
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
