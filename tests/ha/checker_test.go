package ha

import (
	"fmt"
	"sort"
	"testing"
	"time"
)

// hold is the time one attempt of a client took the lock for its own.
type hold struct {
	who      string
	from, to time.Time
	// ended is false while the client has not said that the hold is over.
	ended bool
	rev   int64
}

// holdsOf returns the holds of the journal by their beginning.
func holdsOf(events []event) []hold {
	var holds []hold
	open := map[string]int{}
	for _, e := range events {
		if e.kind == acquired {
			open[e.who] = len(holds)
			holds = append(holds, hold{who: e.who, from: e.at, rev: e.rev})
			continue
		}
		if i, held := open[e.who]; held && e.kind.endsHold() {
			holds[i].to, holds[i].ended = e.at, true
			delete(open, e.who)
		}
	}
	sort.SliceStable(holds, func(i, j int) bool { return holds[i].from.Before(holds[j].from) })
	return holds
}

// check returns what is wrong in the journal; nothing when the lock never
// had more than one holder.
func check(events []event) []string {
	holds := holdsOf(events)
	if len(holds) == 0 {
		return nil
	}
	start := holds[0].from
	var wrong []string
	// last is the hold that ends the latest of those that began earlier
	last := holds[0]
	for _, h := range holds[1:] {
		if !last.ended || h.from.Before(last.to) {
			wrong = append(wrong, fmt.Sprintf("%s held the lock from +%s while %s held it from +%s to +%s",
				h.who, h.from.Sub(start), last.who, last.from.Sub(start), last.to.Sub(start)))
		}
		if last.ended && (!h.ended || h.to.After(last.to)) {
			last = h
		}
	}
	return wrong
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
