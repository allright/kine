package lease

import "testing"

// The watch of the storage fails with the compaction error: the lessor
// lists the leases again and goes on ending them.
func TestFeedRestartsAfterCompaction(t *testing.T) {
	t.Skip("TODO: not written yet")
}

// A lease is in the storage and no event of it came: after the reconcile it
// is known to the lessor and ends in its time.
func TestReconcileFindsMissedLease(t *testing.T) {
	t.Skip("TODO: not written yet")
}

// After the context of Run is cancelled no goroutine of the lessor is left
// (goleak).
func TestRunStopsOnContextCancel(t *testing.T) {
	t.Skip("TODO: not written yet")
}
