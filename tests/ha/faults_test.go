//go:build ha

package ha

import (
	"context"
	"fmt"
	"os"
	"testing"
	"time"
)

const (
	// handOverLimit is how long after the death of a holder the next client
	// may wait for the lock: the lease of 3 seconds, the grace of another
	// kine of 2 to 3 seconds, a poll of a second, and room for the machine.
	handOverLimit = 10 * time.Second
	// patience is how long a test waits for what must happen at all, on a
	// loaded machine, before it gives up. The limits of the scenarios are
	// checked apart, by the times of the journal.
	patience = time.Minute
	// measuresEnv names a file the tests append the measured times to, a
	// line of the scenario and the milliseconds each.
	measuresEnv = "KINE_HA_MEASURES"
)

// measured writes one measured time into the log of the test and into the
// file of the run.
func measured(t *testing.T, what string, took time.Duration) {
	t.Helper()
	t.Logf("%s: %s", what, took.Round(time.Millisecond))
	path := os.Getenv(measuresEnv)
	if path == "" {
		return
	}
	file, err := os.OpenFile(path, os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0o644)
	if err != nil {
		t.Fatal(err)
	}
	defer file.Close()
	fmt.Fprintf(file, "%s\t%s\t%d\n", t.Name(), what, took.Milliseconds())
}

// holderAndWaiter brings the stand to where every scenario begins: the
// first client holds the lock through the first kine, and the second one
// has got the answer to its acquire through the second kine and waits.
func holderAndWaiter(t *testing.T, s *stand, ttl int64) (first, second *attempt) {
	t.Helper()
	a, b := s.contender("a", 0), s.contender("b", 1)
	a.ttl, b.ttl = ttl, ttl
	first = a.contend(t.Context(), 0)
	s.wait(t, first, patience, acquired, acquiredDead, refused)
	second = b.contend(t.Context(), 0)
	answer := s.wait(t, second, patience, txnAnswered, refused)
	if answer.kind != txnAnswered || answer.note != "" {
		t.Fatalf("the acquire of the second client: %s %s, want an answer without an error", answer.kind, answer.note)
	}
	if _, holds := s.said(first, acquired); !holds {
		t.Fatal("the first client has not got the free lock")
	}
	return first, second
}

// wantHandOver checks what every scenario with one holder at a time must
// show: both clients have got an answer to their acquire, the second one
// while the first held the lock, and the second has got the lock, not
// before the first one gave it up. It returns the two moments.
func wantHandOver(t *testing.T, s *stand, first, second *attempt) (gaveUp, got time.Time) {
	t.Helper()
	var end event
	for _, k := range []kind{released, lost, killed} {
		if e, said := s.said(first, k); said {
			end = e
		}
	}
	if end.kind == "" {
		t.Fatal("the first client still holds the lock")
	}
	for _, a := range []*attempt{first, second} {
		if answer, said := s.said(a, txnAnswered); !said || answer.note != "" {
			t.Errorf("the acquire of %s: answered %v, error %q; want an answer without an error", a.who, said, answer.note)
		}
	}
	if answer, _ := s.said(second, txnAnswered); !answer.at.Before(end.at) {
		t.Errorf("the acquire of the second client was answered %s after the first one gave the lock up: it has not waited for it", answer.at.Sub(end.at))
	}
	taken := s.wait(t, second, patience, acquired, acquiredDead, refused)
	if taken.kind != acquired {
		t.Fatalf("the second client has not got the lock: %s %s", taken.kind, taken.note)
	}
	if taken.at.Before(end.at) {
		t.Errorf("the second client has got the lock %s before the first one gave it up", end.at.Sub(taken.at))
	}
	return end.at, taken.at
}

// wantUnlocked makes the attempt give the lock up and checks that it could.
func wantUnlocked(t *testing.T, s *stand, a *attempt) {
	t.Helper()
	a.release()
	if done := s.wait(t, a, patience, unlocked, lost, killed); done.kind != unlocked || done.note != "" {
		t.Errorf("%s gives the lock up: %s %s, want it unlocked without an error", a.who, done.kind, done.note)
	}
}

// killHolder kills the holder of the lock, with its kine or without, and
// checks when the waiting client of the other kine gets the lock.
func killHolder(t *testing.T, withKine bool) {
	s := newStand(t, standOptions{})
	first, second := holderAndWaiter(t, s, sessionTTL)

	ctx, cancel := context.WithTimeout(t.Context(), requestLimit)
	defer cancel()
	// the last renewal the servers have of the lease is not earlier than
	// this moment: the lease may not end before its time to live after it
	renewedAt, err := first.renewOnce(ctx)
	if err != nil {
		t.Fatalf("the last keep alive of the holder: %v", err)
	}
	first.kill()
	if withKine {
		s.kines[0].kill()
	}

	killedAt, got := wantHandOver(t, s, first, second)
	if lived := got.Sub(renewedAt); lived < sessionTTL*time.Second {
		t.Errorf("the second client has got the lock %s after the last renewal of the lease of the holder, want not earlier than %d seconds", lived, sessionTTL)
	}
	if waited := got.Sub(killedAt); waited > handOverLimit {
		t.Errorf("the second client has got the lock %s after the kill of the holder, want not later than %s", waited, handOverLimit)
	}
	measured(t, "from the kill of the holder to the lock of the next", got.Sub(killedAt))
	wantUnlocked(t, s, second)
}

// The holder of the lock and its kine are killed: the client that waits at
// the other kine gets the lock when that kine has ended the lease, not
// earlier than its time to live and not later than 10 seconds.
func TestKillHolderKine(t *testing.T) {
	killHolder(t, true)
}

// Only the holder is killed: its own kine ends the lease at its time to
// live, and the client of the other kine gets the lock.
func TestKillHolderOnly(t *testing.T) {
	killHolder(t, false)
}
