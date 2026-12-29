package lease

import "testing"

// The tests of this package run on pkg/drivers/memory, time is the virtual
// time of testing/synctest.

// The number of a new lease is taken: the next one is tried. After 10 taken
// numbers in a row the grant fails.
func TestGrantRetriesOnCollision(t *testing.T) {
	t.Skip("TODO: not written yet")
}

// A grant with a time to live of 0, below 0, or of 1<<30 fails with
// ErrLeaseTTLTooLarge and stores nothing.
func TestGrantRejectsBadTTL(t *testing.T) {
	t.Skip("TODO: not written yet")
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
