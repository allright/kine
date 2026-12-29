package conformance

import "testing"

// The requests here are the ones kube-apiserver sends, built by the same
// client package it uses.

// Create transaction (mod revision is 0, then put, else get): the first one
// succeeds, the second one does not and returns the stored value.
func TestK8sCreate(t *testing.T) {
	t.Skip("TODO")
}

// Update by revision: with the current revision it succeeds, with a stale
// one it does not and returns the current value and revision.
func TestK8sUpdate(t *testing.T) {
	t.Skip("TODO")
}

// Delete by revision: with a stale revision it does not delete and returns
// the current value, with the current one it deletes the key.
func TestK8sDelete(t *testing.T) {
	t.Skip("TODO")
}

// Five keys of a prefix are listed in pages of 2 at the revision of the
// first page, with a sixth key written in between: every page reports More
// and the Count of keys left, the five keys come once each and in order, the
// sixth does not come.
func TestK8sListPaged(t *testing.T) {
	t.Skip("TODO")
}

// A key of a prefix is created, updated and deleted after a list, then the
// prefix is watched from the list revision: the three events come in that
// order, each with the previous value; a key outside the prefix is not seen.
func TestK8sWatchPrefix(t *testing.T) {
	t.Skip("TODO")
}

// A progress request on a watch stream is answered with a progress
// notification whose revision is not less than that of the last write.
func TestK8sWatchProgress(t *testing.T) {
	t.Skip("TODO")
}

// The history is compacted the way kube-apiserver does it, then a list at a
// compacted revision fails with the compaction error.
func TestK8sCompact(t *testing.T) {
	t.Skip("TODO")
}

// A key under a 5 second lease that nobody renews disappears, not earlier
// than the lease allows, and its watcher sees the delete.
func TestK8sEventExpires(t *testing.T) {
	t.Skip("TODO")
}

// A key is rewritten under a new 5 second lease every 2 seconds: in 15
// seconds it never disappears.
func TestK8sMasterLeaseRewrite(t *testing.T) {
	t.Skip("TODO")
}
