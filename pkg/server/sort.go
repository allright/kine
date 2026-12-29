package server

import (
	"cmp"
	"slices"

	"go.etcd.io/etcd/api/v3/etcdserverpb"
)

// sortKVs orders keys by create revision; keys created at the same revision
// stay in the order of their names in both directions.
func sortKVs(kvs []*KeyValue, order etcdserverpb.RangeRequest_SortOrder) {
	slices.SortFunc(kvs, func(a, b *KeyValue) int {
		byRevision := cmp.Compare(a.CreateRevision, b.CreateRevision)
		if order == etcdserverpb.RangeRequest_DESCEND {
			byRevision = -byRevision
		}
		return cmp.Or(byRevision, cmp.Compare(a.Key, b.Key))
	})
}
