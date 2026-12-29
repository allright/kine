package server_test

import "testing"

// The peer addresses of the only member are updated: the list of members
// returns the new addresses, and the client address stays.
func TestMemberUpdateIsReturnedByMemberList(t *testing.T) {
	t.Skip("TODO: peer addresses of the only member")
}

// The peer addresses of a member that does not exist are updated: the answer
// is "member not found", and the list of members does not change.
func TestMemberUpdateUnknownMember(t *testing.T) {
	t.Skip("TODO: update of an unknown member")
}
