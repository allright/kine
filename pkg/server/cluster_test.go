package server_test

import (
	"errors"
	"slices"
	"testing"

	"github.com/k3s-io/kine/pkg/server"
	"go.etcd.io/etcd/api/v3/etcdserverpb"
	"go.etcd.io/etcd/api/v3/v3rpc/rpctypes"
)

// checkMember checks that the list of members holds one member with the number 0
// and the given addresses.
func checkMember(t *testing.T, kv *server.KVServerBridge, clientURL string, peerURLs []string) {
	t.Helper()
	resp, err := kv.MemberList(t.Context(), &etcdserverpb.MemberListRequest{})
	if err != nil {
		t.Fatal(err)
	}
	if len(resp.Members) != 1 {
		t.Fatalf("members = %v, want one", resp.Members)
	}
	member := resp.Members[0]
	if member.ID != 0 || !slices.Equal(member.ClientURLs, []string{clientURL}) || !slices.Equal(member.PeerURLs, peerURLs) {
		t.Errorf("member = %v, want the number 0, client address %q, peer addresses %q", member, clientURL, peerURLs)
	}
}

// The peer addresses of the only member are updated: the list of members
// returns the new addresses, and the client address stays.
func TestMemberUpdateIsReturnedByMemberList(t *testing.T) {
	kv := server.New(nil, nil, "http", 0, "")
	const clientURL = "http://127.0.0.1:2379"
	checkMember(t, kv, clientURL, []string{clientURL})

	for _, peerURLs := range [][]string{
		{"https://10.0.0.1:2380"},
		{"https://10.0.0.2:2380", "https://10.0.0.3:2380"},
	} {
		resp, err := kv.MemberUpdate(t.Context(), &etcdserverpb.MemberUpdateRequest{ID: 0, PeerURLs: peerURLs})
		if err != nil {
			t.Fatal(err)
		}
		if resp.Header == nil || len(resp.Members) != 1 || !slices.Equal(resp.Members[0].PeerURLs, peerURLs) {
			t.Errorf("answer to the update = %v, want a header and one member at %q", resp, peerURLs)
		}
		checkMember(t, kv, clientURL, peerURLs)
	}
}

// The peer addresses of a member that does not exist are updated: the answer
// is "member not found", and the list of members does not change.
func TestMemberUpdateUnknownMember(t *testing.T) {
	kv := server.New(nil, nil, "http", 0, "")
	const clientURL = "http://127.0.0.1:2379"

	resp, err := kv.MemberUpdate(t.Context(), &etcdserverpb.MemberUpdateRequest{ID: 7, PeerURLs: []string{"https://10.0.0.1:2380"}})
	if !errors.Is(err, rpctypes.ErrGRPCMemberNotFound) {
		t.Errorf("update of member 7: response %v, error %v, want %v", resp, err, rpctypes.ErrGRPCMemberNotFound)
	}
	checkMember(t, kv, clientURL, []string{clientURL})
}

// Peer addresses that are not URLs, or none at all, are refused like in etcd,
// and the list of members does not change.
func TestMemberUpdateBadPeerURLs(t *testing.T) {
	for name, peerURLs := range map[string][]string{
		"none":      nil,
		"not a URL": {"https://10.0.0.1:2380", "10.0.0.2"},
	} {
		t.Run(name, func(t *testing.T) {
			kv := server.New(nil, nil, "http", 0, "")
			const clientURL = "http://127.0.0.1:2379"

			if _, err := kv.MemberUpdate(t.Context(), &etcdserverpb.MemberUpdateRequest{PeerURLs: peerURLs}); !errors.Is(err, rpctypes.ErrGRPCMemberBadURLs) {
				t.Errorf("update to %q: error %v, want %v", peerURLs, err, rpctypes.ErrGRPCMemberBadURLs)
			}
			checkMember(t, kv, clientURL, []string{clientURL})
		})
	}
}
