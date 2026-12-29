package conformance

import "testing"

// A hundred grants, half of them one after another and half at once, give a
// hundred different lease numbers.
func TestGrantUniqueIDs(t *testing.T) {
	t.Skip("TODO: not written yet")
}

// A lease of 2 seconds that is kept alive is still there after 5 seconds:
// every answer of the keep alive carries its number and a time to live above
// zero.
func TestKeepAliveExtends(t *testing.T) {
	t.Skip("TODO: not written yet")
}

// The keep alive of a lease that was never granted is answered with a time
// to live of 0, and the client closes its keep alive channel.
func TestKeepAliveUnknownLeaseReturnsZeroTTL(t *testing.T) {
	t.Skip("TODO: not written yet")
}

// The revoke of a lease that was never granted, and the second revoke of a
// granted one, fail with ErrLeaseNotFound.
func TestRevokeUnknownLease(t *testing.T) {
	t.Skip("TODO: not written yet")
}

// A lease of 2 seconds that nobody keeps alive ends: its keep alive is
// answered with a time to live of 0 not earlier than 2 seconds and not later
// than 15 seconds after the grant. The test polls and does not sleep a fixed
// time: etcd ends a lease some time after its time to live.
func TestLeaseExpires(t *testing.T) {
	t.Skip("TODO: not written yet")
}

// Only on kine: a grant that asks for a lease number of its own is refused
// with InvalidArgument, kine chooses the number. etcd grants such a lease,
// so the test is skipped there.
func TestGrantWithIDRejectedOnKine(t *testing.T) {
	t.Skip("TODO: not written yet")
}
