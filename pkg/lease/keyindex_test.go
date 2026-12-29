package lease

import (
	"testing"

	"github.com/google/go-cmp/cmp"
	"github.com/k3s-io/kine/pkg/server"
)

// The index follows the writes of the keys: a key is under the lease of its
// latest write, an older write that comes late changes nothing, a write
// under no lease or under a number of the old kind takes the key out.
func TestKeyIndexFollowsWrites(t *testing.T) {
	const first, second = server.FirstLeaseID, server.FirstLeaseID + 1
	type write struct {
		key      string
		lease    int64
		revision int64
	}
	tests := []struct {
		name   string
		writes []write
		want   map[int64]map[string]int64
	}{
		{"two keys of one lease", []write{{"a", first, 1}, {"b", first, 2}}, map[int64]map[string]int64{first: {"a": 1, "b": 2}}},
		{"written again under the same lease", []write{{"a", first, 1}, {"a", first, 2}}, map[int64]map[string]int64{first: {"a": 2}}},
		{"moved to another lease", []write{{"a", first, 1}, {"b", first, 2}, {"a", second, 3}}, map[int64]map[string]int64{first: {"b": 2}, second: {"a": 3}}},
		{"the last key of a lease moved", []write{{"a", first, 1}, {"a", second, 2}}, map[int64]map[string]int64{second: {"a": 2}}},
		{"an older write comes late", []write{{"a", second, 3}, {"a", first, 1}}, map[int64]map[string]int64{second: {"a": 3}}},
		{"the same write comes twice", []write{{"a", first, 1}, {"a", first, 1}}, map[int64]map[string]int64{first: {"a": 1}}},
		{"written again under no lease", []write{{"a", first, 1}, {"a", 0, 2}}, map[int64]map[string]int64{}},
		{"written again under a number of the old kind", []write{{"a", first, 1}, {"a", 60, 2}}, map[int64]map[string]int64{}},
		{"never under a lease", []write{{"a", 0, 1}, {"b", server.FirstLeaseID - 1, 2}}, map[int64]map[string]int64{}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			index := newKeyIndex()
			for _, w := range tt.writes {
				index.put(w.key, w.lease, w.revision)
			}
			if diff := cmp.Diff(tt.want, index.byLease); diff != "" {
				t.Errorf("keys by lease (-want +got):\n%s", diff)
			}
			if got, want := len(index.holders), countKeys(tt.want); got != want {
				t.Errorf("the index holds %d keys, want %d", got, want)
			}
		})
	}
}

func countKeys(byLease map[int64]map[string]int64) int {
	count := 0
	for _, keys := range byLease {
		count += len(keys)
	}
	return count
}

// After a new list of the storage the index is the list, and what it has
// seen written after the revision the list is sure up to: a key deleted
// while nobody watched is dropped.
func TestKeyIndexResetKeepsLaterWrites(t *testing.T) {
	const lease = server.FirstLeaseID
	index := newKeyIndex()
	index.put("deleted-unseen", lease, 2)
	index.put("listed", lease, 3)
	index.put("moved-unseen", lease, 4)
	index.put("written-after-the-list", lease, 9)

	listed := []*server.KeyValue{
		{Key: "listed", Lease: lease, ModRevision: 3},
		{Key: "moved-unseen", Lease: lease + 1, ModRevision: 6},
		{Key: "new", Lease: lease, ModRevision: 7},
	}
	index.reset(listed, 8)

	want := map[int64]map[string]int64{
		lease:     {"listed": 3, "new": 7, "written-after-the-list": 9},
		lease + 1: {"moved-unseen": 6},
	}
	if diff := cmp.Diff(want, index.byLease); diff != "" {
		t.Errorf("keys by lease after the reset (-want +got):\n%s", diff)
	}
}
