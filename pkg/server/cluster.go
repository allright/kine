package server

import (
	"context"
	"errors"
	"strings"

	"go.etcd.io/etcd/api/v3/etcdserverpb"
	"go.etcd.io/etcd/api/v3/v3rpc/rpctypes"
	"go.etcd.io/etcd/client/pkg/v3/types"
	"google.golang.org/grpc/metadata"
)

// explicit interface check
var _ etcdserverpb.ClusterServer = (*KVServerBridge)(nil)

func (s *KVServerBridge) MemberAdd(context.Context, *etcdserverpb.MemberAddRequest) (*etcdserverpb.MemberAddResponse, error) {
	return nil, errors.New("member add is not supported")
}

func (s *KVServerBridge) MemberRemove(context.Context, *etcdserverpb.MemberRemoveRequest) (*etcdserverpb.MemberRemoveResponse, error) {
	return nil, errors.New("member remove is not supported")
}

// MemberUpdate remembers the peer addresses of the only member until kine is
// restarted. They mean nothing to kine: there are no peers to talk to.
func (s *KVServerBridge) MemberUpdate(ctx context.Context, r *etcdserverpb.MemberUpdateRequest) (*etcdserverpb.MemberUpdateResponse, error) {
	// the only member has the number 0, the one in the response headers
	if r.ID != 0 {
		return nil, rpctypes.ErrGRPCMemberNotFound
	}
	// the etcd server leaves this check to its client; a client of another kind
	// would otherwise get its bad addresses back from the list of members
	if _, err := types.NewURLs(r.PeerURLs); err != nil {
		return nil, rpctypes.ErrGRPCMemberBadURLs
	}

	s.peerURLsMu.Lock()
	s.peerURLs = r.PeerURLs
	s.peerURLsMu.Unlock()

	return &etcdserverpb.MemberUpdateResponse{
		Header:  &etcdserverpb.ResponseHeader{},
		Members: s.members(ctx),
	}, nil
}

func (s *KVServerBridge) MemberList(ctx context.Context, r *etcdserverpb.MemberListRequest) (*etcdserverpb.MemberListResponse, error) {
	return &etcdserverpb.MemberListResponse{
		Header:  &etcdserverpb.ResponseHeader{},
		Members: s.members(ctx),
	}, nil
}

func (s *KVServerBridge) MemberPromote(context.Context, *etcdserverpb.MemberPromoteRequest) (*etcdserverpb.MemberPromoteResponse, error) {
	return nil, errors.New("member promote is not supported")
}

// members returns the only member, the server itself. Until it is given peer
// addresses, they are the address that the client connected to.
func (s *KVServerBridge) members(ctx context.Context) []*etcdserverpb.Member {
	s.peerURLsMu.Lock()
	peerURLs := s.peerURLs
	s.peerURLsMu.Unlock()

	listenURL := authorityURL(ctx, s.limited.scheme)
	if len(peerURLs) == 0 {
		peerURLs = []string{listenURL}
	}
	return []*etcdserverpb.Member{
		{
			Name:       "kine",
			ClientURLs: []string{listenURL},
			PeerURLs:   peerURLs,
		},
	}
}

// authorityURL returns the URL of the authority (host) that the client connected to.
// If no scheme is included in the authority data, the provided scheme is used. If no
// authority data is provided, the default etcd endpoint is used.
func authorityURL(ctx context.Context, scheme string) string {
	authority := "127.0.0.1:2379"
	if md, ok := metadata.FromIncomingContext(ctx); ok {
		authList := md.Get(":authority")
		if len(authList) > 0 {
			authority = authList[0]
			// etcd v3.5 encodes the endpoint address list as "#initially=[ADDRESS1;ADDRESS2]"
			if strings.HasPrefix(authority, "#initially=[") {
				authority = strings.TrimPrefix(authority, "#initially=[")
				authority = strings.TrimSuffix(authority, "]")
				authority = strings.ReplaceAll(authority, ";", ",")
				return authority
			}
		}
	}
	return scheme + "://" + authority
}
