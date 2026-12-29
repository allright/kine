package sqllog

import (
	"context"
	"sync"
)

// settledRevision is the place the poll loop has reached: every revision up to
// it has been seen as a row, as a fill record or as compacted, and its event
// has been sent to watchers. It is ready once the poll loop has read the log
// that was there when it started.
type settledRevision struct {
	mu      sync.Mutex
	rev     int64
	ready   bool
	changed chan struct{}
}

// advance raises the revision, never lowers it, and wakes the waiters.
func (s *settledRevision) advance(rev int64, ready bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.rev = max(s.rev, rev)
	s.ready = ready
	if s.changed != nil {
		close(s.changed)
		s.changed = nil
	}
}

func (s *settledRevision) current() int64 {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.rev
}

// wait returns the revision once it is ready and has reached rev.
func (s *settledRevision) wait(ctx context.Context, rev int64) (int64, error) {
	for {
		s.mu.Lock()
		if s.ready && s.rev >= rev {
			defer s.mu.Unlock()
			return s.rev, nil
		}
		if s.changed == nil {
			s.changed = make(chan struct{})
		}
		changed := s.changed
		s.mu.Unlock()

		select {
		case <-changed:
		case <-ctx.Done():
			return 0, ctx.Err()
		}
	}
}

// WaitSettled returns when every revision up to rev has been seen by the poll
// loop and its event sent to watchers. The only error is the one of ctx.
func (s *SQLLog) WaitSettled(ctx context.Context, rev int64) error {
	_, err := s.settled.wait(ctx, rev)
	return err
}

// SettledRevision returns the revision the poll loop has reached, once it has
// read the log that was there when it started.
func (s *SQLLog) SettledRevision(ctx context.Context) (int64, error) {
	return s.settled.wait(ctx, 0)
}
