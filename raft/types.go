// Package raft is a from-scratch implementation of the Raft consensus
// algorithm (Ongaro & Ousterhout, 2014) with pre-vote, durable write-ahead
// logging, log compaction and InstallSnapshot.
package raft

import "context"

// EntryType distinguishes client commands from internal bookkeeping entries.
type EntryType uint8

const (
	// EntryNormal carries an opaque client command.
	EntryNormal EntryType = iota
	// EntryNoop is appended by a new leader so it can commit entries from
	// earlier terms (Raft paper §5.4.2). It is never delivered to the service.
	EntryNoop
)

// Entry is a single replicated log record.
type Entry struct {
	Index uint64
	Term  uint64
	Type  EntryType
	Data  []byte
}

// ApplyMsg is delivered, in order, on the node's apply channel. Exactly one of
// the two shapes is populated: a committed command, or a snapshot to install.
type ApplyMsg struct {
	// Committed command.
	Index   uint64
	Term    uint64
	Command []byte

	// Snapshot installation (when IsSnapshot is true).
	IsSnapshot    bool
	Snapshot      []byte
	SnapshotIndex uint64
	SnapshotTerm  uint64
}

type RequestVoteArgs struct {
	Term         uint64
	CandidateID  string
	LastLogIndex uint64
	LastLogTerm  uint64
	// PreVote probes whether a real election would succeed without
	// disturbing anybody's term (Raft thesis §9.6).
	PreVote bool
}

type RequestVoteReply struct {
	Term        uint64
	VoteGranted bool
}

type AppendEntriesArgs struct {
	Term         uint64
	LeaderID     string
	PrevLogIndex uint64
	PrevLogTerm  uint64
	Entries      []Entry
	LeaderCommit uint64
}

type AppendEntriesReply struct {
	Term    uint64
	Success bool
	// Fast log-backtracking hints (avoid O(n) round trips on divergence).
	ConflictIndex uint64
	ConflictTerm  uint64
}

type InstallSnapshotArgs struct {
	Term              uint64
	LeaderID          string
	LastIncludedIndex uint64
	LastIncludedTerm  uint64
	Data              []byte
}

type InstallSnapshotReply struct {
	Term uint64
}

// Handler is the receiving side of the Raft RPCs. *Node implements it.
type Handler interface {
	HandleRequestVote(*RequestVoteArgs) *RequestVoteReply
	HandleAppendEntries(*AppendEntriesArgs) *AppendEntriesReply
	HandleInstallSnapshot(*InstallSnapshotArgs) *InstallSnapshotReply
}

// Transport is the sending side. Implementations: MemNetwork (tests, fault
// injection) and TCPTransport (net/rpc over TCP).
type Transport interface {
	RequestVote(ctx context.Context, to string, a *RequestVoteArgs) (*RequestVoteReply, error)
	AppendEntries(ctx context.Context, to string, a *AppendEntriesArgs) (*AppendEntriesReply, error)
	InstallSnapshot(ctx context.Context, to string, a *InstallSnapshotArgs) (*InstallSnapshotReply, error)
}
