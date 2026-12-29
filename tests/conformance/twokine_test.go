package conformance

import "testing"

// Two kine servers on one PostgreSQL database; the tests need the
// kine-postgres target.

// A lease granted through the first kine and kept alive through the second
// one is still there after more than its time to live.
func TestLeaseGrantedOnOneRenewedOnOther(t *testing.T) {
	t.Skip("TODO: not written yet")
}

// The first kine granted a lease and was stopped: the second kine ends the
// lease.
func TestLeaseExpiresWhenGranterGone(t *testing.T) {
	t.Skip("TODO: not written yet")
}
