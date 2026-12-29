package lease

import (
	"context"
	"errors"
	"fmt"
	"math"
	"sync"
	"testing"

	"github.com/k3s-io/kine/pkg/drivers"
	"github.com/k3s-io/kine/pkg/drivers/memory"
	"github.com/k3s-io/kine/pkg/server"
)

// The tests of this package run on pkg/drivers/memory, time is the virtual
// time of testing/synctest.

// newStorage returns a started in-memory storage.
func newStorage(t *testing.T) server.Backend {
	t.Helper()
	_, storage, err := memory.New(t.Context(), &sync.WaitGroup{}, &drivers.Config{DisableHealthKey: true})
	if err != nil {
		t.Fatal(err)
	}
	if err := storage.Start(t.Context()); err != nil {
		t.Fatal(err)
	}
	return storage
}

// stored returns the record of the lease, nil when there is none.
func stored(ctx context.Context, t *testing.T, storage server.Backend, id int64) *server.KeyValue {
	t.Helper()
	_, kv, err := storage.Get(ctx, fmt.Sprintf("/kine/leases/%d", id), 0, false)
	if err != nil {
		t.Fatalf("reading the record of the lease %d: %v", id, err)
	}
	return kv
}

// A granted lease has a number from 1<<30 that fits the 32 bit lease column,
// and a record /kine/leases/<number> with the time to live as its value. The
// record itself is under no lease: the key expiry of an older kine would
// take it for a key to delete.
func TestGrantStoresRecord(t *testing.T) {
	ctx := t.Context()
	storage := newStorage(t)

	id, err := New(storage).Grant(ctx, 60)
	if err != nil {
		t.Fatalf("grant: %v", err)
	}
	if id < server.FirstLeaseID || id > math.MaxInt32 {
		t.Errorf("lease number %d, want one from %d to %d", id, server.FirstLeaseID, math.MaxInt32)
	}
	if server.IsLegacyLease(id) {
		t.Errorf("lease number %d is taken for a number of the old kind", id)
	}
	record := stored(ctx, t, storage, id)
	if record == nil {
		t.Fatalf("no record of the lease %d", id)
	}
	if string(record.Value) != "60" || record.Lease != 0 {
		t.Errorf("record has the value %q under the lease %d, want %q under no lease", record.Value, record.Lease, "60")
	}
}

// The number of a new lease is taken: the next one is tried. After 10 taken
// numbers in a row the grant fails.
func TestGrantRetriesOnCollision(t *testing.T) {
	const taken, free = server.FirstLeaseID + 7, server.FirstLeaseID + 8

	t.Run("the next number is taken", func(t *testing.T) {
		ctx := t.Context()
		storage := newStorage(t)
		lessor := New(storage)
		numbers := []int64{taken, taken, free}
		lessor.newID = func() int64 {
			id := numbers[0]
			numbers = numbers[1:]
			return id
		}

		for _, want := range []int64{taken, free} {
			id, err := lessor.Grant(ctx, 60)
			if err != nil || id != want {
				t.Fatalf("grant: lease %d, error %v, want lease %d", id, err, want)
			}
			if stored(ctx, t, storage, id) == nil {
				t.Errorf("no record of the lease %d", id)
			}
		}
	})

	t.Run("the grant fails after 10 taken numbers", func(t *testing.T) {
		ctx := t.Context()
		lessor := New(newStorage(t))
		tried := 0
		lessor.newID = func() int64 {
			tried++
			return taken
		}
		if _, err := lessor.Grant(ctx, 60); err != nil {
			t.Fatalf("first grant: %v", err)
		}

		tried = 0
		id, err := lessor.Grant(ctx, 60)
		if !errors.Is(err, errNoFreeID) || id != 0 {
			t.Errorf("grant: lease %d, error %v, want no lease and %v", id, err, errNoFreeID)
		}
		if tried != 10 {
			t.Errorf("%d numbers were tried, want 10", tried)
		}
	})
}

// A grant with a time to live of 0, below 0, or of 1<<30 fails with
// ErrLeaseTTLTooLarge and stores nothing.
func TestGrantRejectsBadTTL(t *testing.T) {
	for _, ttl := range []int64{0, -1, 1 << 30} {
		t.Run(fmt.Sprint(ttl), func(t *testing.T) {
			ctx := t.Context()
			storage := newStorage(t)

			id, err := New(storage).Grant(ctx, ttl)
			if !errors.Is(err, server.ErrLeaseTTLTooLarge) || id != 0 {
				t.Errorf("grant: lease %d, error %v, want no lease and %v", id, err, server.ErrLeaseTTLTooLarge)
			}
			if _, records, err := storage.List(ctx, "/kine/leases/", "/kine/leases0", 0, 0, true); err != nil || len(records) != 0 {
				t.Errorf("%d lease records stored, error %v, want none", len(records), err)
			}
		})
	}
}

// The limits of the time to live are granted: 1 second and 1<<30 - 1.
func TestGrantAcceptsTTLLimits(t *testing.T) {
	for _, ttl := range []int64{1, 1<<30 - 1} {
		t.Run(fmt.Sprint(ttl), func(t *testing.T) {
			ctx := t.Context()
			storage := newStorage(t)

			id, err := New(storage).Grant(ctx, ttl)
			if err != nil {
				t.Fatalf("grant: %v", err)
			}
			if record := stored(ctx, t, storage, id); record == nil || string(record.Value) != fmt.Sprint(ttl) {
				t.Errorf("record of the lease is %v, want the value %d", record, ttl)
			}
		})
	}
}

// The storage refuses the record with an error of its own: the grant returns
// it at once and tries no other number.
func TestGrantReturnsStorageError(t *testing.T) {
	down := errors.New("storage is down")
	lessor := New(&failingStorage{Backend: newStorage(t), err: down})
	tried := 0
	lessor.newID = func() int64 {
		tried++
		return server.FirstLeaseID
	}

	id, err := lessor.Grant(t.Context(), 60)
	if !errors.Is(err, down) || id != 0 {
		t.Errorf("grant: lease %d, error %v, want no lease and %v", id, err, down)
	}
	if tried != 1 {
		t.Errorf("%d numbers were tried, want 1", tried)
	}
}

// failingStorage answers every request the lessor makes with its error and
// counts them.
type failingStorage struct {
	server.Backend
	err      error
	requests int
}

func (s *failingStorage) Get(context.Context, string, int64, bool) (int64, *server.KeyValue, error) {
	s.requests++
	return 0, nil, s.err
}

func (s *failingStorage) Create(context.Context, string, []byte, int64) (int64, error) {
	s.requests++
	return 0, s.err
}

func (s *failingStorage) Update(context.Context, string, []byte, int64, int64) (int64, *server.KeyValue, bool, error) {
	s.requests++
	return 0, nil, false, s.err
}

func (s *failingStorage) Delete(context.Context, string, int64) (int64, *server.KeyValue, bool, error) {
	s.requests++
	return 0, nil, false, s.err
}

// The renewal of a lease that has no record is answered with a time to live
// of 0 and no error.
func TestRenewMissingLeaseReturnsZero(t *testing.T) {
	ttl, err := New(newStorage(t)).Renew(t.Context(), server.FirstLeaseID+5)
	if err != nil || ttl != 0 {
		t.Errorf("renew: time to live %d, error %v, want 0 and no error", ttl, err)
	}
}

// The renewal of a lease is answered with its time to live and writes its
// record anew: the same value under no lease at a later revision, which is
// how every kine sees the renewal.
func TestRenewRewritesRecord(t *testing.T) {
	ctx := t.Context()
	storage := newStorage(t)
	lessor := New(storage)
	id, err := lessor.Grant(ctx, 60)
	if err != nil {
		t.Fatalf("grant: %v", err)
	}
	granted := stored(ctx, t, storage, id)

	ttl, err := lessor.Renew(ctx, id)
	if err != nil || ttl != 60 {
		t.Fatalf("renew: time to live %d, error %v, want 60 and no error", ttl, err)
	}
	renewed := stored(ctx, t, storage, id)
	if renewed == nil {
		t.Fatal("no record of the lease after its renewal")
	}
	if renewed.ModRevision <= granted.ModRevision || renewed.CreateRevision != granted.CreateRevision {
		t.Errorf("record is at the revision %d, created at %d, want a revision after %d and created at %d", renewed.ModRevision, renewed.CreateRevision, granted.ModRevision, granted.CreateRevision)
	}
	if string(renewed.Value) != "60" || renewed.Lease != 0 {
		t.Errorf("record has the value %q under the lease %d, want %q under no lease", renewed.Value, renewed.Lease, "60")
	}
}

// The storage answers with an error: Renew returns an error and never a
// time to live.
func TestRenewDuringOutageReturnsError(t *testing.T) {
	t.Skip("TODO: not written yet")
}

// Two renewals of one lease at once: both are answered with the time to
// live of the lease, none with 0.
func TestRenewRetriesOnConcurrentRenew(t *testing.T) {
	t.Skip("TODO: not written yet")
}

// The lease number 60, below 1<<30: Renew answers with a time to live of 0,
// Revoke with ErrLeaseNotFound, and the storage gets no request.
func TestLegacyIDIsNotRenewedOrRevoked(t *testing.T) {
	t.Skip("TODO: not written yet")
}

// With 10 000 live leases a grant fails with ResourceExhausted.
func TestGrantRefusedAboveLimit(t *testing.T) {
	t.Skip("TODO: not written yet")
}
