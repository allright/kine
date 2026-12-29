package conformance

import (
	"sync"
	"testing"

	"go.etcd.io/etcd/api/v3/etcdserverpb"
	clientv3 "go.etcd.io/etcd/client/v3"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// A hundred grants, half of them one after another and half at once, give a
// hundred different lease numbers.
func TestGrantUniqueIDs(t *testing.T) {
	conform(t, func(t testing.TB, c *clientv3.Client) {
		const inRow, atOnce = 50, 50
		ctx := requestContext(t)

		type granted struct {
			id  clientv3.LeaseID
			err error
		}
		results := make(chan granted, inRow+atOnce)
		grantOne := func() {
			lease, err := c.Grant(ctx, 60)
			if err != nil {
				results <- granted{err: err}
				return
			}
			results <- granted{id: lease.ID}
		}
		for range inRow {
			grantOne()
		}
		var wg sync.WaitGroup
		for range atOnce {
			wg.Go(grantOne)
		}
		wg.Wait()
		close(results)

		ids := map[clientv3.LeaseID]bool{}
		for result := range results {
			if result.err != nil {
				t.Fatalf("lease grant: %v", result.err)
			}
			if result.id == clientv3.NoLease {
				t.Fatal("lease grant returned the number 0, which means no lease")
			}
			ids[result.id] = true
		}
		if len(ids) != inRow+atOnce {
			t.Errorf("%d grants gave %d different lease numbers, want %d", inRow+atOnce, len(ids), inRow+atOnce)
		}
	})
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
	if currentTarget(t) == targetEtcd {
		t.Skip("etcd grants a lease with the number the client asks for")
	}
	conform(t, func(t testing.TB, c *clientv3.Client) {
		const id = 1<<30 + 7
		ctx := requestContext(t)
		leases := etcdserverpb.NewLeaseClient(c.ActiveConnection())

		resp, err := leases.LeaseGrant(ctx, &etcdserverpb.LeaseGrantRequest{TTL: 60, ID: id})
		if status.Code(err) != codes.InvalidArgument {
			t.Fatalf("grant of the lease %d: answer %v, error %v, want the code InvalidArgument", id, resp, err)
		}
	})
}
