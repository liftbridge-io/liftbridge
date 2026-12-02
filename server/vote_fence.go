package server

import (
	"errors"

	"github.com/hashicorp/raft"
)

// voteFenceTransport wraps the metadata Raft transport so that, while fenced
// returns true, this server neither grants nor requests votes (and pre-votes): a
// server that lost its data has forgotten its log and the votes it cast, and
// granting votes then could elect a leader missing committed entries (#563).
// The transport is embedded, so the optional interfaces Raft checks for
// (pre-vote, closing) still hold.
type voteFenceTransport struct {
	*raft.NetworkTransport
	consumer chan raft.RPC
	fenced   func() bool
}

func newVoteFenceTransport(tr *raft.NetworkTransport, fenced func() bool, stop <-chan struct{}) *voteFenceTransport {
	t := &voteFenceTransport{
		NetworkTransport: tr,
		consumer:         make(chan raft.RPC),
		fenced:           fenced,
	}
	go t.forward(stop)
	return t
}

// errVoteFenced is returned for this server's own vote requests while it's
// fenced. (Raft counts a pre-vote failing with "unexpected command" as granted:
// this error must not say that.)
var errVoteFenced = errors.New("this server lost its data and doesn't vote until it has caught up")

// RequestVote sends a vote request, unless fenced: the server's vote for
// itself counts too, so it must not campaign.
func (t *voteFenceTransport) RequestVote(id raft.ServerID, target raft.ServerAddress,
	args *raft.RequestVoteRequest, resp *raft.RequestVoteResponse) error {
	if t.fenced() {
		return errVoteFenced
	}
	return t.NetworkTransport.RequestVote(id, target, args, resp)
}

// RequestPreVote sends a pre-vote request, unless fenced (see RequestVote).
func (t *voteFenceTransport) RequestPreVote(id raft.ServerID, target raft.ServerAddress,
	args *raft.RequestPreVoteRequest, resp *raft.RequestPreVoteResponse) error {
	if t.fenced() {
		return errVoteFenced
	}
	return t.NetworkTransport.RequestPreVote(id, target, args, resp)
}

// Consumer returns the RPCs Raft handles: every RPC, except the vote requests
// refused while fenced.
func (t *voteFenceTransport) Consumer() <-chan raft.RPC {
	return t.consumer
}

func (t *voteFenceTransport) forward(stop <-chan struct{}) {
	in := t.NetworkTransport.Consumer()
	for {
		var rpc raft.RPC
		select {
		case rpc = <-in:
		case <-stop:
			return
		}
		if t.refuse(rpc) {
			continue
		}
		select {
		case t.consumer <- rpc:
		case <-stop:
			return
		}
	}
}

// refuse answers a vote request with a refusal if fenced, and reports whether
// it did. The answer carries the request's term, so it neither makes the
// candidate step down nor counts as a vote.
func (t *voteFenceTransport) refuse(rpc raft.RPC) bool {
	switch req := rpc.Command.(type) {
	case *raft.RequestVoteRequest:
		if !t.fenced() {
			return false
		}
		rpc.Respond(&raft.RequestVoteResponse{
			RPCHeader: t.header(req.RPCHeader),
			Term:      req.Term,
			Granted:   false,
		}, nil)
		return true
	case *raft.TimeoutNowRequest:
		// A leadership transfer to this server: it must not campaign.
		if !t.fenced() {
			return false
		}
		rpc.Respond(nil, errVoteFenced)
		return true
	case *raft.RequestPreVoteRequest:
		if !t.fenced() {
			return false
		}
		rpc.Respond(&raft.RequestPreVoteResponse{
			RPCHeader: t.header(req.RPCHeader),
			Term:      req.Term,
			Granted:   false,
		}, nil)
		return true
	}
	return false
}

// header is this server's RPC header for an answer to a request with the
// given header.
func (t *voteFenceTransport) header(req raft.RPCHeader) raft.RPCHeader {
	// The NATS transport's address is the server ID.
	return raft.RPCHeader{
		ProtocolVersion: req.ProtocolVersion,
		ID:              []byte(t.LocalAddr()),
		Addr:            []byte(t.LocalAddr()),
	}
}
