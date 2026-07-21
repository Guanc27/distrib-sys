// kvraft_server — Raft-backed replicated key-value store node.
//
// Client writes go through the Raft consensus module before being applied
// to the local KV store.
//
// Architecture:
//
//	Client ──Put(k,v)──▶ Leader.KVStore.Put
//	                          │
//	                          ▼
//	                     raft.Start(command)
//	                          │
//	             ┌────────────┼────────────┐
//	             ▼            ▼            ▼
//	         Follower1   Follower2     (self)
//	         AppendEntries              local log
//	             │            │
//	             └─────┬──────┘
//	               majority ACK → commit
//	                    │
//	              commitCh ◀── applyLoop
//	                    │
//	              store.Put(k,v)
//	                    │
//	              Put returns ok=true to client
//
// Run:
//
//	go run ./server --id=0 --config=nodeconfig.json
//	go run ./server --id=1 --config=nodeconfig.json
//	go run ./server --id=2 --config=nodeconfig.json
package main

import (
	"context"
	"flag"
	"fmt"
	"log"
	"net"
	"strings"
	"sync"
	"time"

	"github.com/Guanc27/distrib-sys/raft-kv/config"
	"github.com/Guanc27/distrib-sys/raft-kv/internal/store"
	pb "github.com/Guanc27/distrib-sys/raft-kv/proto"
	"github.com/Guanc27/distrib-sys/raft-kv/raft"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// pendingPut tracks an in-flight Put that is waiting for its log entry to be committed.
type pendingPut struct {
	term int64
	ch   chan struct{} // closed when the entry is committed (or leadership is lost)
}

// Server wraps the Raft instance and implements the KVStore gRPC service.
type Server struct {
	pb.UnimplementedKVStoreServer
	pb.UnimplementedRaftRPCServer

	id  int32
	cfg *config.ClusterConfig
	rf  *raft.Raft

	mu           sync.Mutex
	st           *store.Store
	pending      map[int64]*pendingPut // log index → waiting Put handler
	lastLeaderId int32                 // tracks leader id from AppendEntries for GetPrimary & redirect
}

func newServer(id int32, cfg *config.ClusterConfig) *Server {
	commitCh := make(chan raft.ApplyMsg, 100)
	s := &Server{
		id:           id,
		cfg:          cfg,
		st:           store.New(),
		pending:      make(map[int64]*pendingPut),
		lastLeaderId: -1, // -1 means unknown
	}
	s.rf = raft.New(id, cfg, commitCh)
	go s.applyLoop(commitCh)
	return s
}

// ── KVStore service ───────────────────────────────────────────────────────

// Put routes the write through the Raft log. The call blocks until the entry
// is committed (or leadership is lost).

func (s *Server) Put(_ context.Context, req *pb.PutRequest) (*pb.PutResponse, error) {

	command := encodeCommand(req.Key, req.Value)
	index, term, isLeader := s.rf.Start(command)

	if !isLeader {
		s.mu.Lock()
		leaderId := s.lastLeaderId
		s.mu.Unlock()

		// return address if leader is known,
		if leaderId >= 0 && leaderId < int32(len(s.cfg.Nodes)) {
			return &pb.PutResponse{
				Ok:           false,
				RedirectAddr: s.cfg.Nodes[leaderId].ClientAddr,
			}, nil
		}
		return &pb.PutResponse{Ok: false}, nil
	}

	s.mu.Lock()
	ch := make(chan struct{})
	s.pending[index] = &pendingPut{term: term, ch: ch}
	s.mu.Unlock()

	select {
	case <-ch:
		s.mu.Lock()
		pending, found := s.pending[index]
		delete(s.pending, index)
		s.mu.Unlock()

		if !found || pending.term != term {
			return &pb.PutResponse{Ok: false}, nil
		}

		return &pb.PutResponse{Ok: true}, nil

	case <-time.After(1 * time.Second):
		s.mu.Lock()
		delete(s.pending, index)
		s.mu.Unlock()

		return &pb.PutResponse{Ok: false}, nil
	}
}

// Get reads from the local store. Reads are "stale" — they do not go through
// Raft and may return an older value if this node is a partitioned leader.

func (s *Server) Get(_ context.Context, req *pb.GetRequest) (*pb.GetResponse, error) {
	s.mu.Lock()
	entry, found := s.st.Get(req.Key) // entry is (value, term), struct
	s.mu.Unlock()
	return &pb.GetResponse{Found: found, Value: entry.Value}, nil
}

// GetPrimary returns the ID and client address of the current Raft leader.
// Every node must answer correctly, not just the leader itself.
//
// AppendEntries RPCs (the leader always sends its own ID in LeaderId).
func (s *Server) GetPrimary(_ context.Context, _ *pb.Empty) (*pb.GetPrimaryResponse, error) {

	// that updates the leader ID whenever AppendEntries is called (the leader sends its ID in LeaderId).

	_, isLeader := s.rf.GetState()

	if isLeader {
		// leader returns itself as primary
		return &pb.GetPrimaryResponse{PrimaryId: s.id, PrimaryAddr: s.cfg.Nodes[s.id].ClientAddr}, nil
	}

	// follower returns last known leader from AppendEntries capture
	s.mu.Lock()
	leaderId := s.lastLeaderId
	s.mu.Unlock()

	if leaderId >= 0 && leaderId < int32(len(s.cfg.Nodes)) {
		return &pb.GetPrimaryResponse{PrimaryId: leaderId, PrimaryAddr: s.cfg.Nodes[leaderId].ClientAddr}, nil
	}

	return nil, status.Error(codes.Unavailable, "leader unknown")
}

// ── RaftRPC service (forwarded to raft.Raft) ─────────────────────────────

func (s *Server) RequestVote(ctx context.Context, req *pb.RequestVoteArgs) (*pb.RequestVoteReply, error) {
	return s.rf.RequestVote(ctx, req)
}

func (s *Server) AppendEntries(ctx context.Context, req *pb.AppendEntriesArgs) (*pb.AppendEntriesReply, error) {
	// get req.LeaderId from *pb.AppendEntriesArgs
	// then update lastLeaderId so GetPrimary and Put redirect can use it
	s.mu.Lock()
	s.lastLeaderId = req.LeaderId
	s.mu.Unlock()

	// forward to raft handler, which returns (*pb.AppendEntriesReply, error)
	return s.rf.AppendEntries(ctx, req)
}

func (s *Server) InstallSnapshot(ctx context.Context, req *pb.InstallSnapshotArgs) (*pb.InstallSnapshotReply, error) {
	return s.rf.InstallSnapshot(ctx, req)
}

// ── Apply loop ────────────────────────────────────────────────────────────

// applyLoop reads committed entries from commitCh, applies them to the store,
// and wakes any Put handler waiting on that index.

func (s *Server) applyLoop(commitCh <-chan raft.ApplyMsg) {
	for msg := range commitCh {

		op, key, value := decodeCommand(msg.Command)
		s.mu.Lock()

		// only apply put cmds to store
		if op == "put" {
			s.st.Put(key, value)
		}

		pending, found := s.pending[msg.Index]
		if found {
			// close ch to wake Put handler; handler checks if term still matches
			// if term doesn't match, Put handler will see pending.term != msg.Term
			close(pending.ch)
		}

		s.mu.Unlock()
	}
}

// encodeCommand produces the wire format for a KV put command sent through Raft.
// Format: "put:<key>:<value>"
func encodeCommand(key, value string) string {
	return fmt.Sprintf("put:%s:%s", key, value)
}

// decodeCommand parses a command string back into its components.
// Returns (op, key, value).
func decodeCommand(cmd string) (op, key, value string) {
	parts := strings.SplitN(cmd, ":", 3)
	if len(parts) < 2 {
		return "", "", ""
	}
	if len(parts) == 3 {
		return parts[0], parts[1], parts[2]
	}
	return parts[0], parts[1], ""
}

// currentLeaderAddr returns the client address of the current Raft leader,
// or empty string if the leader is unknown.

func (s *Server) currentLeaderAddr() string {
	// Raft does not directly expose the leader's ID to the server.
	// One approach: store the last known leaderID in the Server struct,
	// updated whenever AppendEntries is called (the leader sends its ID).
	s.mu.Lock()
	leaderId := s.lastLeaderId
	s.mu.Unlock()
	if leaderId >= 0 && leaderId < int32(len(s.cfg.Nodes)) {
		return s.cfg.Nodes[leaderId].ClientAddr
	}
	return ""
}

// ── main ──────────────────────────────────────────────────────────────────

func main() {
	idFlag := flag.Int("id", -1, "node ID (0, 1, or 2)")
	cfgPath := flag.String("config", "nodeconfig.json", "path to nodeconfig.json")
	flag.Parse()

	if *idFlag < 0 {
		fmt.Fprintln(flag.CommandLine.Output(), "Usage: kvraft_server --id=<0|1|2> [--config=nodeconfig.json]")
		flag.PrintDefaults()
		log.Fatal("--id is required")
	}

	cfg, err := config.Load(*cfgPath)
	if err != nil {
		log.Fatalf("load config: %v", err)
	}

	self, err := cfg.Self(int32(*idFlag))
	if err != nil {
		log.Fatalf("config: %v", err)
	}

	srv := newServer(self.ID, cfg)

	// KVStore gRPC server (client-facing).
	// Bind on all interfaces so Docker port mapping works; the advertised address
	// (self.ClientAddr) is what GetPrimary returns to clients.
	_, clientPort, _ := net.SplitHostPort(self.ClientAddr)
	clientLis, err := net.Listen("tcp", ":"+clientPort)
	if err != nil {
		log.Fatalf("listen client %s: %v", self.ClientAddr, err)
	}
	clientGRPC := grpc.NewServer()
	pb.RegisterKVStoreServer(clientGRPC, srv)

	// RaftRPC gRPC server (peer-to-peer).
	_, peerPort, _ := net.SplitHostPort(self.PeerAddr)
	peerLis, err := net.Listen("tcp", ":"+peerPort)
	if err != nil {
		log.Fatalf("listen peer %s: %v", self.PeerAddr, err)
	}
	peerGRPC := grpc.NewServer()
	pb.RegisterRaftRPCServer(peerGRPC, srv)

	log.Printf("[node %d] listening | client=%s peer=%s", self.ID, self.ClientAddr, self.PeerAddr)

	errCh := make(chan error, 2)
	go func() { errCh <- clientGRPC.Serve(clientLis) }()
	go func() { errCh <- peerGRPC.Serve(peerLis) }()

	log.Fatal(<-errCh)
}
