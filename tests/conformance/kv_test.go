package conformance

import "testing"

// A key is written and read back: the value is the written one, the create
// and mod revisions equal the revision of the write. A second write gives a
// greater mod revision, equal to the revision of that write.
func TestPutGetSingleKey(t *testing.T) {
	t.Skip("TODO")
}

// A key is written twice: the create revision after the second write is the
// one of the first write, the mod revision is greater.
func TestCreateRevisionSurvivesUpdate(t *testing.T) {
	t.Skip("TODO")
}

// A key is written, deleted and written again: the create revision of the
// new key is greater than that of the old one and equals its mod revision.
func TestCreateRevisionNewAfterRecreate(t *testing.T) {
	t.Skip("TODO")
}

// A key is written three times: its version is 1, 2 and 3.
func TestKeyVersionCountsWrites(t *testing.T) {
	t.Skip("TODO")
}
