package ha

import (
	"testing"
	"time"
)

// check returns what is wrong in the journal; nothing when the lock never
// had more than one holder.
func check(events []event) []string {
	return nil
}

// at is a moment of a made-up journal, in milliseconds from its start.
func at(ms int) time.Time {
	return time.Unix(1000, 0).Add(time.Duration(ms) * time.Millisecond)
}

func TestCheckerFindsTwoHolders(t *testing.T) {
	overlapping := []event{
		{at: at(0), who: "a#1", kind: acquired, rev: 5},
		{at: at(100), who: "b#1", kind: acquired, rev: 7},
		{at: at(150), who: "a#1", kind: released},
		{at: at(300), who: "b#1", kind: released},
	}
	want := []string{"b#1 held the lock from +100ms while a#1 held it from +0s to +150ms"}
	got := check(overlapping)
	if len(got) != 1 || got[0] != want[0] {
		t.Errorf("check of a journal with two holders for 50 ms:\n got %q\nwant %q", got, want)
	}
}
