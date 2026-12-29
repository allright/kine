package server

import (
	"slices"
	"testing"

	"go.etcd.io/etcd/api/v3/etcdserverpb"
)

func keyNames(kvs []*KeyValue) []string {
	names := make([]string, 0, len(kvs))
	for _, kv := range kvs {
		names = append(names, kv.Key)
	}
	return names
}

// Keys created after the given revision are dropped, a key created at the
// revision itself stays.
func TestPruneByRevision(t *testing.T) {
	t.Skip("TODO: drop keys above the greatest create revision")
}

// Keys are ordered by create revision, ascending or descending; keys with the
// same create revision are ordered by name.
func TestSortKVs(t *testing.T) {
	kvs := []*KeyValue{
		{Key: "d", CreateRevision: 7},
		{Key: "a", CreateRevision: 9},
		{Key: "c", CreateRevision: 3},
		{Key: "b", CreateRevision: 7},
	}
	tests := []struct {
		name  string
		order etcdserverpb.RangeRequest_SortOrder
		want  []string
	}{
		{"ascending", etcdserverpb.RangeRequest_ASCEND, []string{"c", "b", "d", "a"}},
		{"descending", etcdserverpb.RangeRequest_DESCEND, []string{"a", "b", "d", "c"}},
		{"no order given is ascending", etcdserverpb.RangeRequest_NONE, []string{"c", "b", "d", "a"}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := slices.Clone(kvs)
			sortKVs(got, tt.order)
			if names := keyNames(got); !slices.Equal(names, tt.want) {
				t.Errorf("order = %q, want %q", names, tt.want)
			}
		})
	}
}

// Sorting by key, version, mod revision or value, and filtering by mod
// revision or by the least create revision, are refused as before.
func TestRangeUnsupportedSortStillRejected(t *testing.T) {
	t.Skip("TODO: other sort targets and filters stay unsupported")
}

// A sorted range over more than 10000 keys is refused with
// ResourceExhausted instead of being read into memory.
func TestListSortedRefusesHugeRange(t *testing.T) {
	t.Skip("TODO: bound the size of a sorted range")
}
