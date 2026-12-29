package lease

import (
	"context"
	"errors"
	"fmt"
	"math"
	"sync"
	"testing"
	"testing/synctest"

	"github.com/k3s-io/kine/pkg/drivers"
	"github.com/k3s-io/kine/pkg/drivers/memory"
	"github.com/k3s-io/kine/pkg/server"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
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

// The largest lease number is the largest value of the 32 bit lease column
// of the SQL storage, where the number is written next to every key of the
// lease.
func TestLargestIDFitsLeaseColumn(t *testing.T) {
	if largest := int64(server.FirstLeaseID + idCount - 1); largest != math.MaxInt32 {
		t.Errorf("largest lease number is %d, want %d", largest, math.MaxInt32)
	}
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
	down := errors.New("storage is down")

	t.Run("the read fails", func(t *testing.T) {
		ttl, err := New(&failingStorage{Backend: newStorage(t), err: down}).Renew(t.Context(), server.FirstLeaseID+5)
		if !errors.Is(err, down) || ttl != 0 {
			t.Errorf("renew: time to live %d, error %v, want 0 and %v", ttl, err, down)
		}
	})

	t.Run("the write fails", func(t *testing.T) {
		ctx := t.Context()
		storage := newStorage(t)
		id, err := New(storage).Grant(ctx, 60)
		if err != nil {
			t.Fatalf("grant: %v", err)
		}

		ttl, err := New(&readOnlyStorage{Backend: storage, err: down}).Renew(ctx, id)
		if !errors.Is(err, down) || ttl != 0 {
			t.Errorf("renew: time to live %d, error %v, want 0 and %v", ttl, err, down)
		}
	})
}

// readOnlyStorage reads, and answers every update with its error.
type readOnlyStorage struct {
	server.Backend
	err error
}

func (s *readOnlyStorage) Update(context.Context, string, []byte, int64, int64) (int64, *server.KeyValue, bool, error) {
	return 0, nil, false, s.err
}

// A record that does not hold a time to live is not renewed: Renew returns
// an error, not a time to live.
func TestRenewBrokenRecordReturnsError(t *testing.T) {
	for _, value := range []string{"", "soon", "0", "-5", "1073741824"} {
		t.Run(value, func(t *testing.T) {
			ctx := t.Context()
			storage := newStorage(t)
			const id = server.FirstLeaseID + 5
			if _, err := storage.Create(ctx, fmt.Sprintf("/kine/leases/%d", id), []byte(value), 0); err != nil {
				t.Fatal(err)
			}
			written := stored(ctx, t, storage, id)

			ttl, err := New(storage).Renew(ctx, id)
			if err == nil || ttl != 0 {
				t.Errorf("renew: time to live %d, error %v, want 0 and an error", ttl, err)
			}
			if left := stored(ctx, t, storage, id); left == nil || left.ModRevision != written.ModRevision {
				t.Errorf("record is %v after the renewal, want it untouched at the revision %d", left, written.ModRevision)
			}
		})
	}
}

// Two renewals of one lease at once: both are answered with the time to
// live of the lease, none with 0.
func TestRenewRetriesOnConcurrentRenew(t *testing.T) {
	grantOn := func(t *testing.T, storage server.Backend) int64 {
		t.Helper()
		id, err := New(storage).Grant(t.Context(), 60)
		if err != nil {
			t.Fatalf("grant: %v", err)
		}
		return id
	}

	// the 5th try goes through
	for _, overtaken := range []int{1, 4} {
		t.Run(fmt.Sprintf("overtaken %d times", overtaken), func(t *testing.T) {
			storage := newStorage(t)
			id := grantOn(t, storage)
			racing := &racingStorage{Backend: storage, races: overtaken}

			ttl, err := New(racing).Renew(t.Context(), id)
			if err != nil || ttl != 60 {
				t.Errorf("renew: time to live %d, error %v, want 60 and no error", ttl, err)
			}
			if racing.updates != overtaken+1 {
				t.Errorf("%d writes of the record, want %d", racing.updates, overtaken+1)
			}
		})
	}

	t.Run("overtaken 5 times: an error, never a time to live of 0", func(t *testing.T) {
		storage := newStorage(t)
		id := grantOn(t, storage)
		racing := &racingStorage{Backend: storage, races: 5}

		ttl, err := New(racing).Renew(t.Context(), id)
		if !errors.Is(err, errRenewOvertaken) || ttl != 0 {
			t.Errorf("renew: time to live %d, error %v, want 0 and %v", ttl, err, errRenewOvertaken)
		}
		if racing.updates != 5 {
			t.Errorf("%d writes of the record, want 5", racing.updates)
		}
	})

	t.Run("revoked meanwhile: a time to live of 0", func(t *testing.T) {
		ctx := t.Context()
		storage := newStorage(t)
		id := grantOn(t, storage)
		racing := &racingStorage{Backend: storage, deletes: true}

		ttl, err := New(racing).Renew(ctx, id)
		if err != nil || ttl != 0 {
			t.Errorf("renew: time to live %d, error %v, want 0 and no error", ttl, err)
		}
		if stored(ctx, t, storage, id) != nil {
			t.Error("the renewal brought the record of the revoked lease back")
		}
	})

	t.Run("two renewals at once", func(t *testing.T) {
		storage := newStorage(t)
		id := grantOn(t, storage)
		lessor := New(storage)
		type renewed struct {
			ttl int64
			err error
		}
		results := make(chan renewed, 2)
		var wg sync.WaitGroup
		for range cap(results) {
			wg.Go(func() {
				ttl, err := lessor.Renew(t.Context(), id)
				results <- renewed{ttl, err}
			})
		}
		wg.Wait()
		close(results)
		for result := range results {
			if result.err != nil || result.ttl != 60 {
				t.Errorf("renew: time to live %d, error %v, want 60 and no error", result.ttl, result.err)
			}
		}
	})
}

// racingStorage lets another writer get to the record first: before each of
// the first races updates it renews the record itself, or deletes it.
type racingStorage struct {
	server.Backend
	races   int
	deletes bool
	updates int
}

func (s *racingStorage) Update(ctx context.Context, key string, value []byte, revision, lease int64) (int64, *server.KeyValue, bool, error) {
	s.updates++
	if s.deletes {
		if _, _, _, err := s.Backend.Delete(ctx, key, revision); err != nil {
			return 0, nil, false, err
		}
	} else if s.races > 0 {
		s.races--
		if _, _, _, err := s.Backend.Update(ctx, key, value, revision, lease); err != nil {
			return 0, nil, false, err
		}
	}
	return s.Backend.Update(ctx, key, value, revision, lease)
}

// The revoke of a lease deletes its record. A lease without a record, never
// granted or revoked before, is answered with ErrLeaseNotFound.
func TestRevokeDeletesRecord(t *testing.T) {
	ctx := t.Context()
	storage := newStorage(t)
	lessor := New(storage)
	id, err := lessor.Grant(ctx, 60)
	if err != nil {
		t.Fatalf("grant: %v", err)
	}

	if err := lessor.Revoke(ctx, id); err != nil {
		t.Fatalf("revoke: %v", err)
	}
	if left := stored(ctx, t, storage, id); left != nil {
		t.Errorf("record %v is left after the revoke", left)
	}
	if err := lessor.Revoke(ctx, id); !errors.Is(err, server.ErrLeaseNotFound) {
		t.Errorf("second revoke: error %v, want %v", err, server.ErrLeaseNotFound)
	}
	if err := lessor.Revoke(ctx, id+1); !errors.Is(err, server.ErrLeaseNotFound) {
		t.Errorf("revoke of a lease that was never granted: error %v, want %v", err, server.ErrLeaseNotFound)
	}
}

// The SQL storage deletes a key at the revision it has read it at: a renewal
// in between makes the delete report the key as still there. The revoke
// tries again, and after 5 tries fails with an error that is not
// ErrLeaseNotFound: the lease is there.
func TestRevokeOvertakenByRenewal(t *testing.T) {
	for _, tc := range []struct {
		overtaken int
		want      error
		left      bool
	}{
		{overtaken: 1},
		{overtaken: 4},
		{overtaken: 5, want: errRevokeOvertaken, left: true},
	} {
		t.Run(fmt.Sprintf("overtaken %d times", tc.overtaken), func(t *testing.T) {
			ctx := t.Context()
			storage := newStorage(t)
			id, err := New(storage).Grant(ctx, 60)
			if err != nil {
				t.Fatalf("grant: %v", err)
			}

			err = New(&renewedBeforeDelete{Backend: storage, races: tc.overtaken}).Revoke(ctx, id)
			if !errors.Is(err, tc.want) {
				t.Errorf("revoke: error %v, want %v", err, tc.want)
			}
			if left := stored(ctx, t, storage, id) != nil; left != tc.left {
				t.Errorf("record left after the revoke: %v, want %v", left, tc.left)
			}
		})
	}
}

// renewedBeforeDelete answers the first races deletes the way the SQL
// storage does when the key was written after the delete has read it: the
// key as it is now, not deleted.
type renewedBeforeDelete struct {
	server.Backend
	races int
}

func (s *renewedBeforeDelete) Delete(ctx context.Context, key string, revision int64) (int64, *server.KeyValue, bool, error) {
	if s.races == 0 {
		return s.Backend.Delete(ctx, key, revision)
	}
	s.races--
	_, kv, err := s.Backend.Get(ctx, key, 0, false)
	if err != nil {
		return 0, nil, false, err
	}
	rev, kv, _, err := s.Backend.Update(ctx, key, kv.Value, kv.ModRevision, 0)
	return rev, kv, false, err
}

// The storage answers with an error: Revoke returns it, and not
// ErrLeaseNotFound.
func TestRevokeDuringOutageReturnsError(t *testing.T) {
	down := errors.New("storage is down")
	err := New(&failingStorage{Backend: newStorage(t), err: down}).Revoke(t.Context(), server.FirstLeaseID+5)
	if !errors.Is(err, down) {
		t.Errorf("revoke: error %v, want %v", err, down)
	}
}

// The lease number 60, below 1<<30: Renew answers with a time to live of 0,
// Revoke with ErrLeaseNotFound, and the storage gets no request.
func TestLegacyIDIsNotRenewedOrRevoked(t *testing.T) {
	// with 60 go the other numbers the lessor never gives out
	for _, id := range []int64{60, 1, 1<<30 - 1, 0, -1} {
		t.Run(fmt.Sprint(id), func(t *testing.T) {
			ctx := t.Context()
			// any request would fail, and is counted
			storage := &failingStorage{Backend: newStorage(t), err: errors.New("storage must not be asked")}
			lessor := New(storage)

			if ttl, err := lessor.Renew(ctx, id); err != nil || ttl != 0 {
				t.Errorf("renew: time to live %d, error %v, want 0 and no error", ttl, err)
			}
			if err := lessor.Revoke(ctx, id); !errors.Is(err, server.ErrLeaseNotFound) {
				t.Errorf("revoke: error %v, want %v", err, server.ErrLeaseNotFound)
			}
			if storage.requests != 0 {
				t.Errorf("%d requests to the storage, want none", storage.requests)
			}
		})
	}
}

// With 10 000 live leases a grant fails with ResourceExhausted. The leases
// granted by another kine count too.
func TestGrantRefusedAboveLimit(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx := t.Context()
		storage := newStorage(t)
		granter, lessor := New(storage), New(storage)
		for range 9_999 {
			grant(ctx, t, granter, 3600)
		}
		go lessor.Run(ctx)
		synctest.Wait()
		grant(ctx, t, lessor, 3600)

		id, err := lessor.Grant(ctx, 3600)
		if status.Code(err) != codes.ResourceExhausted || id != 0 {
			t.Errorf("grant with 10000 live leases: lease %d, error %v, want no lease and the code ResourceExhausted", id, err)
		}
		if _, records, err := storage.Count(ctx, recordPrefix, recordEnd, 0); err != nil || records != 10_000 {
			t.Errorf("%d records of leases in the storage, error %v, want 10000", records, err)
		}
	})
}

// A lease revoked through this lessor gives its place under the limit of
// live leases back at once, not when the event of the revoke comes.
func TestRevokeFreesPlaceAtOnce(t *testing.T) {
	ctx := t.Context()
	lessor := New(newStorage(t))
	lessor.limit = 1
	id, err := lessor.Grant(ctx, 60)
	if err != nil {
		t.Fatalf("grant: %v", err)
	}
	if _, err := lessor.Grant(ctx, 60); status.Code(err) != codes.ResourceExhausted {
		t.Fatalf("grant at the limit: error %v, want the code ResourceExhausted", err)
	}

	if err := lessor.Revoke(ctx, id); err != nil {
		t.Fatalf("revoke: %v", err)
	}
	if _, err := lessor.Grant(ctx, 60); err != nil {
		t.Errorf("grant after the revoke of the only lease: %v", err)
	}
}

// countedReads is a storage that counts the reads of single keys, and fails
// them when told to.
type countedReads struct {
	server.Backend
	reads int
	down  bool
}

func (s *countedReads) Get(ctx context.Context, key string, revision int64, keysOnly bool) (int64, *server.KeyValue, error) {
	s.reads++
	if s.down {
		return 0, nil, errDown
	}
	return s.Backend.Get(ctx, key, revision, keysOnly)
}

// Exists answers by the memory of the lessor, and reads the storage once
// for a lease that is not there: a lease found is remembered, a number of
// the old kind is no lease and is not asked about.
func TestExists(t *testing.T) {
	ctx := t.Context()
	inner := newStorage(t)
	storage := &countedReads{Backend: inner}
	lessor := New(storage)
	own := grant(ctx, t, lessor, 60)
	foreign := grant(ctx, t, New(inner), 60)

	steps := []struct {
		name      string
		id        int64
		down      bool
		want      bool
		wantErr   error
		wantReads int
	}{
		{name: "a lease of this lessor, by the memory", id: own, want: true, wantReads: 0},
		{name: "a lease of another lessor, by one read", id: foreign, want: true, wantReads: 1},
		{name: "the same lease again, by the memory", id: foreign, want: true, wantReads: 1},
		{name: "a number nobody has granted, by one read", id: server.FirstLeaseID + 7, want: false, wantReads: 2},
		{name: "a number of the old kind, not asked about", id: 60, want: false, wantReads: 2},
		{name: "a lease in the memory while the storage is down", id: own, down: true, want: true, wantReads: 2},
		{name: "an unknown number while the storage is down", id: server.FirstLeaseID + 7, down: true, wantErr: errDown, wantReads: 3},
	}
	for _, step := range steps {
		storage.down = step.down
		got, err := lessor.Exists(ctx, step.id)
		if got != step.want || !errors.Is(err, step.wantErr) {
			t.Errorf("%s: Exists(%d) = %v, %v, want %v, %v", step.name, step.id, got, err, step.want, step.wantErr)
		}
		if storage.reads != step.wantReads {
			t.Errorf("%s: %d reads of the storage so far, want %d", step.name, storage.reads, step.wantReads)
		}
	}
}
