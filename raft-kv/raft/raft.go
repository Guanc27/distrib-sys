// Package raft implements the Raft consensus algorithm.
//
// A Raft instance manages one node's participation in a Raft cluster. It:
//   - elects a leader via RequestVote RPCs
//   - replicates log entries via AppendEntries RPCs
//   - commits entries when a majority have confirmed receipt
//   - sends committed entries to the server via commitCh
//
// References:
//   - Ongaro & Ousterhout — In Search of an Understandable Consensus Algorithm (2014)
//   - https://raft.github.io/raft.pdf
//
// Fields map to the variables in Figure 2 of the Raft paper.
package raft

import (
	"context"
	"log"
	"math/rand"
	"sync"
	"time"

	"github.com/Guanc27/distrib-sys/raft-kv/config"
	ilog "github.com/Guanc27/distrib-sys/raft-kv/internal/log"
	pb "github.com/Guanc27/distrib-sys/raft-kv/proto"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

// RaftState represents the current role of this Raft node.
type RaftState int

const (
	Follower  RaftState = iota
	Candidate           // running an election
	Leader              // currently the leader
)

// Timing constants. These timings can be tuned for the deployment environment.
// The election timeout MUST be significantly larger than the heartbeat interval.
const (
	HeartbeatInterval  = 100 * time.Millisecond
	ElectionTimeoutMin = 150 * time.Millisecond
	ElectionTimeoutMax = 300 * time.Millisecond
	RPCTimeout         = 50 * time.Millisecond
)

// ApplyMsg is sent on commitCh when a log entry is committed and ready to be
// applied to the KV store. The server reads from this channel.
type ApplyMsg struct {
	Index   int64  // 1-indexed log index of the committed entry
	Term    int64  // term in which the entry was created
	Command string // encoded command (e.g. "put:key:value")
}

// Raft is the core consensus state machine.
//
// All exported methods are safe to call from multiple goroutines.
// Internal methods must be called with mu held, unless noted otherwise.
type Raft struct {
	mu sync.Mutex

	// ── Persistent state (Figure 2) ────────────────────────────────────────
	// In a production system these would be written to disk before responding to RPCs.
	// This implementation keeps them in memory for simplicity.

	// currentTerm is the latest term this server has seen.
	// Initialized to 0 on first boot, increases monotonically.
	// INVARIANT: currentTerm is never decreased.
	currentTerm int64

	// votedFor is the candidateId this server voted for in currentTerm,
	// or -1 if it has not voted in the current term.
	// INVARIANT: a server votes for at most one candidate per term.
	votedFor int32

	// log contains all log entries. 1-indexed (index 0 is a sentinel).
	// INVARIANT: log[i].Term <= log[i+1].Term for all i.
	log *ilog.Log

	// ── Volatile state on all servers (Figure 2) ───────────────────────────

	// commitIndex is the index of the highest log entry known to be committed.
	// Initialized to 0, increases monotonically.
	// INVARIANT: commitIndex <= lastApplied is never true (apply must follow commit).
	commitIndex int64

	// lastApplied is the index of the highest log entry applied to the state machine.
	// Initialized to 0, increases monotonically.
	// INVARIANT: lastApplied <= commitIndex always.
	lastApplied int64

	// ── Volatile state on leaders (Figure 2) ───────────────────────────────
	// Reinitialized to their starting values after every election.

	// nextIndex[i] is the index of the next log entry to send to peer i.
	// Initialized to leader's lastIndex+1 after election.
	// INVARIANT: nextIndex[i] >= 1 always.
	nextIndex []int64

	// matchIndex[i] is the index of the highest log entry known to be replicated
	// on peer i. Initialized to 0 after election.
	// INVARIANT: matchIndex[i] < nextIndex[i] always.
	matchIndex []int64

	// ── Node identity ──────────────────────────────────────────────────────

	id    int32
	peers []config.NodeConfig // all nodes including self

	// ── Role and synchronization ───────────────────────────────────────────

	state         RaftState
	electionTimer *time.Timer

	// ── Communication ──────────────────────────────────────────────────────

	// peerConns holds gRPC connections to peer nodes.
	// Initialized in New(); reused across RPCs.
	peerConns map[int32]pb.RaftRPCClient

	// commitCh is written by the apply goroutine (see applyLoop).
	// The server reads from this channel to apply committed entries.
	commitCh chan ApplyMsg

	// dead is set to true by Kill(); used to stop background goroutines.
	dead bool
}

// New creates and starts a Raft instance for the node with the given id.
// commitCh will receive ApplyMsg values for each committed log entry.
// New starts background goroutines; call Kill() to stop them.
func New(id int32, cfg *config.ClusterConfig, commitCh chan ApplyMsg) *Raft {
	rf := NewPaused(id, cfg, commitCh)
	for _, p := range cfg.Peers(id) {
		conn, err := grpc.NewClient(p.PeerAddr,
			grpc.WithTransportCredentials(insecure.NewCredentials()))
		if err != nil {
			log.Fatalf("raft: dial peer %d at %s: %v", p.ID, p.PeerAddr, err)
		}
		rf.peerConns[p.ID] = pb.NewRaftRPCClient(conn)
	}
	rf.Resume()
	return rf
}

// NewPaused creates a Raft instance without starting background goroutines or
// the election timer. Call SetPeerClient for each peer, then Resume to begin
// normal operation. Intended for tests that need to inject in-process transports
// before any RPCs are attempted.
func NewPaused(id int32, cfg *config.ClusterConfig, commitCh chan ApplyMsg) *Raft {
	peers := cfg.Nodes
	n := len(peers)
	return &Raft{
		id:         id,
		peers:      peers,
		log:        ilog.New(),
		votedFor:   -1,
		state:      Follower,
		nextIndex:  make([]int64, n),
		matchIndex: make([]int64, n),
		peerConns:  make(map[int32]pb.RaftRPCClient),
		commitCh:   commitCh,
	}
}

// Resume starts the election timer and apply goroutine. Must be called exactly
// once after NewPaused, after all peer clients have been wired via SetPeerClient.
func (rf *Raft) Resume() {
	rf.mu.Lock()
	rf.resetElectionTimer()
	rf.mu.Unlock()
	go rf.applyLoop()
}

// SetPeerClient replaces the gRPC client used to reach peer id. Used in tests
// to inject bufconn-backed or partitioning proxy clients.
func (rf *Raft) SetPeerClient(id int32, client pb.RaftRPCClient) {
	rf.mu.Lock()
	rf.peerConns[id] = client
	rf.mu.Unlock()
}

// ── Public API ────────────────────────────────────────────────────────────

// Start submits a command to the Raft log. If this node is the leader, the
// command will be replicated to a majority and eventually committed.
//
// Returns:
//   - index:    the log index at which the command will appear if committed
//   - term:     the current term
//   - isLeader: true if this node is currently the leader
//
// If isLeader is false, the command was not submitted and the caller should
// redirect the client to the current leader.
//
// The caller must watch commitCh for an ApplyMsg with the returned index AND
// term. If a different entry appears at that index (different term), the
// original command was lost due to a leadership change.
func (rf *Raft) Start(command string) (index int64, term int64, isLeader bool) {
	rf.mu.Lock()
	defer rf.mu.Unlock()

	if rf.state != Leader {
		return 0, rf.currentTerm, false
	}

	// append to log
	newIdx := rf.log.LastIndex() + 1
	entry := ilog.LogEntry{Index: newIdx, Term: rf.currentTerm, Command: command}
	rf.log.Append(entry)

	// kick off replication to all followers in parallel
	for _, peer := range rf.peers {
		if peer.ID != rf.id {
			go rf.sendAppendEntries(peer.ID)
		}
	}

	return newIdx, rf.currentTerm, true

}

// GetState returns the current term and whether this node believes it is leader.
func (rf *Raft) GetState() (term int64, isLeader bool) {
	rf.mu.Lock()
	defer rf.mu.Unlock()
	return rf.currentTerm, rf.state == Leader
}

// Kill signals all background goroutines to stop. Used by tests.
func (rf *Raft) Kill() {
	rf.mu.Lock()
	rf.dead = true
	rf.mu.Unlock()
}

func (rf *Raft) killed() bool {
	rf.mu.Lock()
	defer rf.mu.Unlock()
	return rf.dead
}

// ── RPC handlers (called by the gRPC server) ──────────────────────────────

// RequestVote handles a vote request from a candidate.
//
// Grant the vote if ALL of the following hold (Raft paper §5.2, §5.4):
//  1. req.Term >= rf.currentTerm (if >, update term and step down to follower)
//  2. rf.votedFor is -1 or req.CandidateId (haven't voted for someone else)
//  3. Candidate's log is at least as up-to-date as ours (election restriction):
//     req.LastLogTerm > rf.log.LastTerm(), OR
//     req.LastLogTerm == rf.log.LastTerm() && req.LastLogIndex >= rf.log.LastIndex()
//
// If the vote is granted, reset the election timer.
func (rf *Raft) RequestVote(_ context.Context, req *pb.RequestVoteArgs) (*pb.RequestVoteReply, error) {

	rf.mu.Lock()
	defer rf.mu.Unlock()

	// we reject if candidate is stale, or term < currentTerm, so reject
	if req.Term < rf.currentTerm {
		return &pb.RequestVoteReply{Term: rf.currentTerm, VoteGranted: false}, nil
	}

	// if candidate has higher term, update term and step down
	if req.Term > rf.currentTerm {
		rf.becomeFollower(req.Term)
	}

	// check if we've alr voted for someone else, since can only vote once
	if rf.votedFor != -1 && rf.votedFor != req.CandidateId {
		return &pb.RequestVoteReply{Term: rf.currentTerm, VoteGranted: false}, nil
	}

	// check if candidate's log is at least as up-to-date as ours
	lastLogTerm := rf.log.LastTerm()
	lastLogIndex := rf.log.LastIndex()
	if req.LastLogTerm < lastLogTerm || (req.LastLogTerm == lastLogTerm && req.LastLogIndex < lastLogIndex) {
		return &pb.RequestVoteReply{Term: rf.currentTerm, VoteGranted: false}, nil
	}

	rf.votedFor = req.CandidateId // vote for candidate, everything passed
	rf.resetElectionTimer()

	return &pb.RequestVoteReply{Term: rf.currentTerm, VoteGranted: true}, nil // give vote

}

// AppendEntries handles a log replication RPC from the leader.
//
// Reject if req.Term < rf.currentTerm.
// If req.Term > rf.currentTerm: update term, step down to follower.
func (rf *Raft) AppendEntries(_ context.Context, req *pb.AppendEntriesArgs) (*pb.AppendEntriesReply, error) {
	rf.mu.Lock()
	defer rf.mu.Unlock()

	// reject if leader is stale
	if req.Term < rf.currentTerm {
		return &pb.AppendEntriesReply{Term: rf.currentTerm, Success: false}, nil
	}

	// leader has higher term so step down
	if req.Term > rf.currentTerm {
		rf.becomeFollower(req.Term)
	}

	// valid heartbeat
	rf.state = Follower
	rf.resetElectionTimer()

	// log consistency check
	if req.PrevLogIndex > 0 {
		prevEntry, found := rf.log.At(req.PrevLogIndex)
		if !found || prevEntry.Term != req.PrevLogTerm {
			// log mismatch, follower's log doesn't match leader's at handoff point
			conflictIndex := rf.log.LastIndex() + 1
			conflict := int64(0) //
			if req.PrevLogIndex <= rf.log.LastIndex() {
				entry, _ := rf.log.At(req.PrevLogIndex)
				conflict = entry.Term
			}
			return &pb.AppendEntriesReply{ // reject by including conflict info for leader
				Term:          rf.currentTerm,
				Success:       false,
				ConflictIndex: conflictIndex,
				ConflictTerm:  conflict,
			}, nil
		}
	}

	// log is consistent, so remove conflicts and append new entries
	rf.log.Truncate(req.PrevLogIndex + 1)
	for _, entry := range req.Entries {
		// convert appended entries from protobuf to internal log format
		logEntry := ilog.LogEntry{Index: entry.Index, Term: entry.Term, Command: entry.Command}
		rf.log.Append(logEntry)
	}

	// advance commitIndex to match leader
	newCommitIndex := req.LeaderCommit
	if newCommitIndex > rf.log.LastIndex() {
		newCommitIndex = rf.log.LastIndex()
	}
	if newCommitIndex > rf.commitIndex {
		rf.commitIndex = newCommitIndex
	}

	return &pb.AppendEntriesReply{Term: rf.currentTerm, Success: true}, nil
}

// InstallSnapshot handles a snapshot from the leader (optional extension only).
func (rf *Raft) InstallSnapshot(_ context.Context, req *pb.InstallSnapshotArgs) (*pb.InstallSnapshotReply, error) {
	rf.mu.Lock()
	defer rf.mu.Unlock()
	return &pb.InstallSnapshotReply{Term: rf.currentTerm}, nil
}

// ── Internal helpers ──────────────────────────────────────────────────────

// resetElectionTimer resets the election timer with a new random timeout.
// Must be called with mu held.
func (rf *Raft) resetElectionTimer() {
	d := ElectionTimeoutMin + time.Duration(rand.Int63n(int64(ElectionTimeoutMax-ElectionTimeoutMin)))
	if rf.electionTimer == nil {
		rf.electionTimer = time.AfterFunc(d, rf.startElection)
	} else {
		rf.electionTimer.Reset(d)
	}
}

// becomeFollower transitions to follower state and updates the term.
// Must be called with mu held.
func (rf *Raft) becomeFollower(term int64) {
	rf.currentTerm = term
	rf.state = Follower
	rf.votedFor = -1
	rf.resetElectionTimer()
}

// startElection is called when the election timer fires. It runs in its own
// goroutine (time.AfterFunc). The node increments its term, votes for itself,
// and sends RequestVote RPCs to all peers in parallel.
func (rf *Raft) startElection() {
	rf.mu.Lock()
	if rf.state == Leader || rf.dead {
		rf.mu.Unlock()
		return
	}
	// transition to candidate
	rf.resetElectionTimer()
	rf.currentTerm++
	rf.state = Candidate
	rf.votedFor = rf.id

	// see state of the RPC by incrementing global term
	currentTerm := rf.currentTerm
	lastLogIndex := rf.log.LastIndex()
	lastLogTerm := rf.log.LastTerm()
	numPeers := len(rf.peers)

	rf.mu.Unlock() // imp to release mu before sending RPCs

	votesCh := make(chan *pb.RequestVoteReply, numPeers-1) // buffered channel to collect votes

	for _, peer := range rf.peers {
		if peer.ID == rf.id {
			continue // skip self
		}

		go func(peerID int32) {
			args := &pb.RequestVoteArgs{
				Term:         currentTerm,
				CandidateId:  rf.id,
				LastLogIndex: lastLogIndex,
				LastLogTerm:  lastLogTerm,
			} // ig this is how we keep track of global term
			reply, err := rf.callRequestVote(peerID, args)
			if err != nil {
				votesCh <- nil
				return
			}
			votesCh <- reply
		}(peer.ID)
	}

	// start go routine to cnt votes
	votes := 1 // count self-vote
	for i := 0; i < numPeers-1; i++ {
		reply := <-votesCh
		if reply == nil {
			continue
		}

		rf.mu.Lock()
		// node should become follower if new term is greater
		if reply.Term > currentTerm {
			rf.becomeFollower(reply.Term)
			rf.mu.Unlock() // must unlock before returning
			return
		}
		rf.mu.Unlock() // Unlock before checking quorum

		// reply is a struct w a int term and a voteGranted bool
		if reply.VoteGranted {
			votes++
		}

		if votes >= rf.quorum() {
			rf.mu.Lock()
			if rf.state == Candidate {
				rf.becomeLeader()
			}
			rf.mu.Unlock()
			return
		}
	}

}

// becomeLeader transitions to leader state, initializes nextIndex/matchIndex,
// and starts the heartbeat loop.
//

func (rf *Raft) becomeLeader() {
	// Must be called with mu held.
	rf.state = Leader

	// save the last index before appending the no-op entry
	lastIndexBeforeNoOp := rf.log.LastIndex()

	// append a no-op entry in the current term for leadership
	// this allows prior-term entries to be committed once
	noOpEntry := ilog.LogEntry{
		Index:   lastIndexBeforeNoOp + 1,
		Term:    rf.currentTerm,
		Command: "", // empty command since this is a no-op
	}
	rf.log.Append(noOpEntry)

	// initialize the leader state
	// after appending the no-op, nextIndex should point to the entry after it
	for i := 0; i < len(rf.peers); i++ {
		rf.nextIndex[i] = lastIndexBeforeNoOp + 1 // assume followers are up-to-date
		rf.matchIndex[i] = 0                      // no entries are replicated yet
	}

	// replication of the no-op entry to all followers immediately after leadership
	for _, peer := range rf.peers {
		if peer.ID != rf.id {
			go rf.sendAppendEntries(peer.ID)
		}
	}

	go rf.sendHeartbeats()

}

// sendHeartbeats sends empty AppendEntries to all peers every HeartbeatInterval.
// Runs until this node is no longer leader or is killed.
func (rf *Raft) sendHeartbeats() {
	for !rf.killed() {
		rf.mu.Lock()
		if rf.state != Leader {
			rf.mu.Unlock()
			return
		}
		peerIDs := make([]int32, 0, len(rf.peers)-1)
		for _, peer := range rf.peers {
			if peer.ID != rf.id { // except self
				peerIDs = append(peerIDs, peer.ID)
			}
		}
		rf.mu.Unlock()

		for _, peerID := range peerIDs { // heartbeats to all peers in parallel
			go rf.sendAppendEntries(peerID) // send heartbeat in parallel
		}
		time.Sleep(HeartbeatInterval)
	}
}

// sendAppendEntries sends an AppendEntries RPC to one peer. Used by both
// the heartbeat loop and the replication loop.
func (rf *Raft) sendAppendEntries(peerID int32) {
	for {
		rf.mu.Lock()
		if rf.state != Leader || rf.dead {
			rf.mu.Unlock()
			return
		}

		// build AppendEntries for this follower
		nextIdx := rf.nextIndex[findPeerIndex(rf.peers, peerID)]
		prevEntry, found := rf.log.At(nextIdx - 1)

		var prevLogIndex, prevLogTerm int64
		if !found {
			prevLogIndex = 0
			prevLogTerm = 0
		} else {
			prevLogIndex = prevEntry.Index
			prevLogTerm = prevEntry.Term
		}

		// collect entries from nextIdx onwards
		entries := rf.log.Entries(nextIdx, rf.log.LastIndex()+1)

		// convert entries to protobuf
		// have to loop the protobuf and log formats are different
		// assign log entries to pointers
		var protoEntries []*pb.LogEntry
		for _, entry := range entries {
			protoEntries = append(protoEntries, &pb.LogEntry{
				Index:   entry.Index,
				Term:    entry.Term,
				Command: entry.Command,
			})
		}

		// append entries rpc args
		args := &pb.AppendEntriesArgs{
			Term:         rf.currentTerm,
			LeaderId:     rf.id,
			PrevLogIndex: prevLogIndex,
			PrevLogTerm:  prevLogTerm,
			Entries:      protoEntries,
			LeaderCommit: rf.commitIndex,
		}

		// save term and peer indx for use after rpc
		term := rf.currentTerm
		peerIdx := findPeerIndex(rf.peers, peerID)
		rf.mu.Unlock()

		// send RPC without lock
		reply, _ := rf.callAppendEntries(peerID, args)

		if reply == nil {
			return // peer unreachable
		}

		rf.mu.Lock()

		// if term changed while RPC was in flight, step down
		if reply.Term > term {
			rf.becomeFollower(reply.Term)
			rf.mu.Unlock()
			return
		}

		if reply.Success {
			// follower accepted entries
			newMatchIndex := prevLogIndex + int64(len(entries))
			rf.matchIndex[peerIdx] = newMatchIndex
			rf.nextIndex[peerIdx] = newMatchIndex + 1
			prevCommit := rf.commitIndex
			rf.advanceCommitIndex()
			// if commitIndex advanced, immediately notify all peers so they
			// don't have to wait up to HeartbeatInterval to learn the new
			// leaderCommit
			if rf.commitIndex > prevCommit {
				for _, peer := range rf.peers {
					if peer.ID != rf.id {
						go rf.sendAppendEntries(peer.ID)
					}
				}
			}
			rf.mu.Unlock()
			return // success, stop retrying
		} else {
			// follower rejected, so dec nextIndex
			if reply.ConflictTerm > 0 {
				// find last entry of ConflictTerm
				for i := rf.log.LastIndex(); i >= 1; i-- {
					entry, _ := rf.log.At(i)
					if entry.Term < reply.ConflictTerm {
						rf.nextIndex[peerIdx] = i + 1
						break
					}
				}
			} else {
				rf.nextIndex[peerIdx] = reply.ConflictIndex
			}

			// ensure nextIndex stays >= 1
			if rf.nextIndex[peerIdx] < 1 {
				rf.nextIndex[peerIdx] = 1
			}

			rf.mu.Unlock()
			// loop continues, retry with earlier entries
		}
	}
}

// helper to find peer index in rf.peers by ID
func findPeerIndex(peers []config.NodeConfig, id int32) int {
	for i, p := range peers {
		if p.ID == id {
			return i
		}
	}
	return 0
}

// advanceCommitIndex checks whether any new entries can be committed.
// An entry at index N is committed if:
//   - log[N].Term == rf.currentTerm (leader only commits its own term's entries)
//   - A majority of nodes have matchIndex[i] >= N
//
// Must be called with mu held.
func (rf *Raft) advanceCommitIndex() {
	// scan from high to low for highest safely replicated index
	for N := rf.log.LastIndex(); N > rf.commitIndex; N-- {
		entry, found := rf.log.At(N)
		if !found {
			continue
		}

		// only commit entries from current term
		if entry.Term != rf.currentTerm {
			continue
		}

		// count how many nodes have this entry
		replicationCount := 1 // self always has all entries
		for i, peer := range rf.peers {
			if peer.ID != rf.id && rf.matchIndex[i] >= N {
				replicationCount++
			}
		}

		// if majority has it, commit
		if replicationCount >= rf.quorum() {
			rf.commitIndex = N
			return
		}
	}
}

// applyLoop runs in a goroutine, draining entries from lastApplied to
// commitIndex and sending them on commitCh. This is the only goroutine that
// writes to commitCh and updates lastApplied.
func (rf *Raft) applyLoop() {
	for !rf.killed() {
		rf.mu.Lock()

		// check if any new entries have been committed
		if rf.lastApplied >= rf.commitIndex {
			rf.mu.Unlock()
			time.Sleep(10 * time.Millisecond)
			continue
		}

		// collect entries to apply
		var toApply []*pb.LogEntry
		for i := rf.lastApplied + 1; i <= rf.commitIndex; i++ {
			entry, found := rf.log.At(i)
			if found {
				toApply = append(toApply, &pb.LogEntry{
					Index:   entry.Index,
					Term:    entry.Term,
					Command: entry.Command,
				})
			}
		}

		rf.mu.Unlock()

		// send each entry without lock
		for _, entry := range toApply {
			rf.commitCh <- ApplyMsg{
				Index:   entry.Index,
				Term:    entry.Term,
				Command: entry.Command,
			}
		}

		rf.mu.Lock()
		rf.lastApplied = rf.commitIndex
		rf.mu.Unlock()
	}
}

// quorum returns the minimum number of nodes (including self) needed for a majority.
func (rf *Raft) quorum() int {
	return len(rf.peers)/2 + 1
}

// peerClient returns the gRPC client for the given peer ID, or nil if not found.
func (rf *Raft) peerClient(id int32) pb.RaftRPCClient {
	return rf.peerConns[id]
}

// callRequestVote sends a RequestVote RPC to peer and returns the reply.
// Must NOT be called with mu held (RPC can block).
func (rf *Raft) callRequestVote(peerID int32, args *pb.RequestVoteArgs) (*pb.RequestVoteReply, error) {
	client := rf.peerClient(peerID)
	if client == nil {
		return nil, nil
	}
	ctx, cancel := context.WithTimeout(context.Background(), RPCTimeout)
	defer cancel()
	return client.RequestVote(ctx, args)
}

// callAppendEntries sends an AppendEntries RPC to peer and returns the reply.
// Must NOT be called with mu held (RPC can block).
func (rf *Raft) callAppendEntries(peerID int32, args *pb.AppendEntriesArgs) (*pb.AppendEntriesReply, error) {
	client := rf.peerClient(peerID)
	if client == nil {
		return nil, nil
	}
	ctx, cancel := context.WithTimeout(context.Background(), RPCTimeout)
	defer cancel()
	return client.AppendEntries(ctx, args)
}
