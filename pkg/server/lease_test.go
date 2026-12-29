package server_test

import (
	"context"
	"errors"
	"io"
	"testing"

	"github.com/k3s-io/kine/pkg/server"
	"go.etcd.io/etcd/api/v3/etcdserverpb"
	"google.golang.org/grpc"
)

// fakeLessor answers with what it is given.
type fakeLessor struct {
	id, ttl int64
	exists  bool
	err     error
}

func (l *fakeLessor) Grant(context.Context, int64) (int64, error) { return l.id, l.err }
func (l *fakeLessor) Renew(context.Context, int64) (int64, error) { return l.ttl, l.err }
func (l *fakeLessor) Revoke(context.Context, int64) error         { return l.err }
func (l *fakeLessor) Exists(context.Context, int64) (bool, error) { return l.exists, l.err }

// keepAliveStream gives out its requests, then ends, and keeps the answers.
type keepAliveStream struct {
	grpc.ServerStream
	ctx      context.Context
	requests []*etcdserverpb.LeaseKeepAliveRequest
	answers  []*etcdserverpb.LeaseKeepAliveResponse
}

func (s *keepAliveStream) Context() context.Context { return s.ctx }

func (s *keepAliveStream) Recv() (*etcdserverpb.LeaseKeepAliveRequest, error) {
	if len(s.requests) == 0 {
		return nil, io.EOF
	}
	req := s.requests[0]
	s.requests = s.requests[1:]
	return req, nil
}

func (s *keepAliveStream) Send(resp *etcdserverpb.LeaseKeepAliveResponse) error {
	s.answers = append(s.answers, resp)
	return nil
}

// An error of the lessor ends the keep alive stream with that error and
// sends no answer: an answer with a time to live of 0 would tell the client
// that its lease is gone.
func TestLeaseKeepAliveLessorErrorEndsStream(t *testing.T) {
	down := errors.New("storage is down")
	kv := server.New(nil, &fakeLessor{err: down}, "", 0, "")
	stream := &keepAliveStream{ctx: t.Context(), requests: []*etcdserverpb.LeaseKeepAliveRequest{{ID: 1 << 30}}}

	if err := kv.LeaseKeepAlive(stream); !errors.Is(err, down) {
		t.Errorf("keep alive ended with %v, want %v", err, down)
	}
	if len(stream.answers) != 0 {
		t.Errorf("keep alive answered %v, want no answer", stream.answers)
	}
}

// Every request of the keep alive stream is answered with its lease and the
// time to live the lessor gives; the stream ends without an error when the
// client is done.
func TestLeaseKeepAliveAnswersEveryRequest(t *testing.T) {
	kv := server.New(nil, &fakeLessor{ttl: 60}, "", 0, "")
	stream := &keepAliveStream{ctx: t.Context(), requests: []*etcdserverpb.LeaseKeepAliveRequest{{ID: 1 << 30}, {ID: 1<<30 + 1}}}

	if err := kv.LeaseKeepAlive(stream); err != nil {
		t.Fatalf("keep alive: %v", err)
	}
	if len(stream.answers) != 2 {
		t.Fatalf("%d answers, want 2", len(stream.answers))
	}
	for i, want := range []int64{1 << 30, 1<<30 + 1} {
		if got := stream.answers[i]; got.ID != want || got.TTL != 60 {
			t.Errorf("answer %d: lease %d with a time to live of %d, want the lease %d with 60", i, got.ID, got.TTL, want)
		}
	}
}

// The errors of the lessor reach the client as they are.
func TestLeaseGrantAndRevokeReturnLessorError(t *testing.T) {
	ctx := t.Context()
	kv := server.New(nil, &fakeLessor{err: server.ErrLeaseTTLTooLarge}, "", 0, "")
	if resp, err := kv.LeaseGrant(ctx, &etcdserverpb.LeaseGrantRequest{TTL: 1 << 30}); !errors.Is(err, server.ErrLeaseTTLTooLarge) || resp != nil {
		t.Errorf("grant: answer %v, error %v, want no answer and %v", resp, err, server.ErrLeaseTTLTooLarge)
	}

	kv = server.New(nil, &fakeLessor{err: server.ErrLeaseNotFound}, "", 0, "")
	if resp, err := kv.LeaseRevoke(ctx, &etcdserverpb.LeaseRevokeRequest{ID: 60}); !errors.Is(err, server.ErrLeaseNotFound) || resp != nil {
		t.Errorf("revoke: answer %v, error %v, want no answer and %v", resp, err, server.ErrLeaseNotFound)
	}
}
