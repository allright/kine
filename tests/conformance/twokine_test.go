package conformance

import (
	"context"
	"testing"
	"time"

	clientv3 "go.etcd.io/etcd/client/v3"
)

// Two kine servers on one PostgreSQL database; the tests need the
// kine-postgres target.

// twoKine starts two kine on one empty database and returns a client of
// each, and what stops the first kine. On another target the test is
// skipped.
func twoKine(t *testing.T) (first, second *clientv3.Client, stopFirst func()) {
	t.Helper()
	target := currentTarget(t)
	if target != targetKinePostgres {
		t.Skipf("two kine on one database need the target %s", targetKinePostgres)
	}
	database := postgresEndpoint(t)
	firstEndpoints, stopFirst := runKine(t, database)
	first = connect(t, target, firstEndpoints)
	second = connect(t, target, startKine(t, database))
	return first, second, stopFirst
}

// A lease granted through the first kine and kept alive through the second
// one is still there after more than its time to live. The time to live is
// 1 second: the first kine reads the renewals from the database once a
// second, so its timer fires at renewals it has not seen yet.
func TestLeaseGrantedOnOneRenewedOnOther(t *testing.T) {
	const (
		ttl        = 1
		renewEvery = 250 * time.Millisecond
		renewFor   = 6 * time.Second
	)
	first, second, _ := twoKine(t)

	ctx, cancel := context.WithTimeout(t.Context(), requestTimeout)
	lease, err := first.Grant(ctx, ttl)
	cancel()
	if err != nil {
		t.Fatalf("lease grant through the first kine: %v", err)
	}

	start := time.Now()
	for renewal := 1; time.Since(start) < renewFor; renewal++ {
		time.Sleep(time.Until(start.Add(time.Duration(renewal) * renewEvery)))
		ctx, cancel := context.WithTimeout(t.Context(), requestTimeout)
		answer, err := second.KeepAliveOnce(ctx, lease.ID)
		cancel()
		if err != nil || answer.TTL != ttl {
			t.Fatalf("keep alive through the second kine %s after the grant: answer %v, error %v, want the time to live %d", time.Since(start), answer, err, ttl)
		}
	}

	ctx, cancel = context.WithTimeout(t.Context(), requestTimeout)
	defer cancel()
	if answer, err := first.KeepAliveOnce(ctx, lease.ID); err != nil || answer.TTL != ttl {
		t.Errorf("keep alive through the first kine after %s of renewals through the second: answer %v, error %v, want the time to live %d", renewFor, answer, err, ttl)
	}
}

// The first kine granted a lease and was stopped: the second kine ends the
// lease.
func TestLeaseExpiresWhenGranterGone(t *testing.T) {
	first, second, stopFirst := twoKine(t)

	leases := grantUnrenewed(t, first)
	stopFirst()
	awaitEnd(t, second, leases)
}
