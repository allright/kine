package server_test

import (
	"slices"
	"testing"

	"github.com/k3s-io/kine/pkg/server"
	"go.etcd.io/etcd/api/v3/etcdserverpb"
)

// A read sorted or filtered by create revision is the read of the queue of
// a mutex: the client opens its watch from the revision of the answer. It
// is answered at the settled revision, with that revision in the header:
// rows the storage shows above it are left out, since a row below them may
// still appear. A plain read, a sorted read at a revision asked for or over
// all keys, and a sorted read on a backend that does not order its
// revisions are answered as before.
func TestSortedRangeReadsAtSettledRevision(t *testing.T) {
	backend := memoryBackend(t)
	var revs []int64
	for _, key := range []string{"/lock/a", "/lock/b", "/lock/c"} {
		rev, err := backend.Create(t.Context(), key, nil, 0)
		if err != nil {
			t.Fatal(err)
		}
		revs = append(revs, rev)
	}
	settled := &settledStub{settled: revs[1]}
	sorted := func(revision int64) *etcdserverpb.RangeRequest {
		r := oldestRange(lockPrefix)
		r.Limit, r.Revision = 0, revision
		return r
	}
	filtered := &etcdserverpb.RangeRequest{Key: []byte(lockPrefix), RangeEnd: []byte("/lock0"), MaxCreateRevision: revs[2]}
	plain := &etcdserverpb.RangeRequest{Key: []byte(lockPrefix), RangeEnd: []byte("/lock0")}
	allSorted := &etcdserverpb.RangeRequest{Key: []byte{0}, RangeEnd: []byte{0}, SortTarget: etcdserverpb.RangeRequest_CREATE, SortOrder: etcdserverpb.RangeRequest_ASCEND}
	cases := []struct {
		name       string
		backend    server.Backend
		request    *etcdserverpb.RangeRequest
		wantKeys   []string
		wantHeader int64
	}{
		{"sorted", ordered(backend, settled), sorted(0), []string{"/lock/a", "/lock/b"}, revs[1]},
		{"filtered", ordered(backend, settled), filtered, []string{"/lock/a", "/lock/b"}, revs[1]},
		{"plain", ordered(backend, settled), plain, []string{"/lock/a", "/lock/b", "/lock/c"}, revs[2]},
		{"sorted at a revision", ordered(backend, settled), sorted(revs[2]), []string{"/lock/a", "/lock/b", "/lock/c"}, revs[2]},
		{"sorted without an order of revisions", backend, sorted(0), []string{"/lock/a", "/lock/b", "/lock/c"}, revs[2]},
		{"sorted over all keys", ordered(backend, settled), allSorted, []string{server.LeaseRecordKey(sessionLease), "/lock/a", "/lock/b", "/lock/c"}, revs[2]},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			kv := server.New(tc.backend, &askedLessor{}, "", 0, "")
			resp, err := kv.Range(t.Context(), tc.request)
			if err != nil {
				t.Fatal(err)
			}
			var keys []string
			for _, kv := range resp.Kvs {
				keys = append(keys, string(kv.Key))
			}
			if !slices.Equal(keys, tc.wantKeys) || resp.Count != int64(len(tc.wantKeys)) {
				t.Errorf("keys %v, count %d; want %v", keys, resp.Count, tc.wantKeys)
			}
			if resp.Header.Revision != tc.wantHeader {
				t.Errorf("header revision %d, want %d", resp.Header.Revision, tc.wantHeader)
			}
		})
	}
}
