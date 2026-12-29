package server

import (
	"go.etcd.io/etcd/api/v3/etcdserverpb"
)

// sortKVs orders keys by create revision; keys created at the same revision
// stay in the order of their names in both directions.
func sortKVs(kvs []*KeyValue, order etcdserverpb.RangeRequest_SortOrder) {
}
