package lease

import "testing"

// A lease was renewed and the lessor has not seen the renewal: when its
// timer fires the delete does not go through, the lease stays and the timer
// is set again.
func TestExpiryIsConditional(t *testing.T) {
	t.Skip("TODO: not written yet")
}

// A lease granted by another kine is deleted later than a lease of this one
// with the same time to live, by the grace period.
func TestForeignLeaseWaitsGrace(t *testing.T) {
	t.Skip("TODO: not written yet")
}
