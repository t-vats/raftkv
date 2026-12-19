package raft

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"math/rand"
	"sync"
	"time"
)

type Role int

const (
	Follower Role = iota
	Candidate
	Leader
)

func (r Role) String() string { return [...]string{"follower", "candidate", "leader"}[r] }

// Config tunes a Node. Zero values get sensible defaults.
type Config struct {
	ID    string
	Peers []string // IDs of every OTHER voting member

	HeartbeatInterval  time.Duration // default 50ms
	ElectionTimeoutMin time.Duration // default 300ms
	ElectionTimeoutMax time.Duration // default 600ms
	RPCTimeout         time.Duration // default 500ms
	MaxEntriesPerRPC   int           // default 256

	Logger *slog.Logger
}

func (c *Config) defaults() {
	if c.HeartbeatInterval == 0 {
		c.HeartbeatInterval = 50 * time.Millisecond
	}
	if c.ElectionTimeoutMin == 0 {
		c.ElectionTimeoutMin = 300 * time.Millisecond
	}
	if c.ElectionTimeoutMax <= c.ElectionTimeoutMin {
		c.ElectionTimeoutMax = 2 * c.ElectionTimeoutMin
	}
	if c.RPCTimeout == 0 {
		c.RPCTimeout = 500 * time.Millisecond
	}
	if c.MaxEntriesPerRPC == 0 {
		c.MaxEntriesPerRPC = 256
	}
	if c.Logger == nil {
		c.Logger = slog.New(slog.NewTextHandler(discard{}, nil))
	}
}

type discard struct{}

func (discard) Write(p []byte) (int, error) { return len(p), nil }

// Status is a point-in-time view of a node, for observability.
type Status struct {
	ID          string `json:"id"`
	Role        string `json:"role"`
	Term        uint64 `json:"term"`
	Leader      string `json:"leader"`
	CommitIndex uint64 `json:"commit_index"`
	LastApplied uint64 `json:"last_applied"`
	LastIndex   uint64 `json:"last_index"`
	SnapIndex   uint64 `json:"snapshot_index"`
}

var ErrStopped = errors.New("raft: node stopped")

// Node is one Raft replica.
type Node struct {
	mu  sync.Mutex
	cfg Config
	tr  Transport
	st  Storage
	log *slog.Logger

	role        Role
	currentTerm uint64
	votedFor    string
	leaderID    string

	// entries[0] is a sentinel holding the snapshot's (Index, Term); real
	// entries follow. The log is addressed by absolute index.
	entries  []Entry
	snapData []byte

	commitIndex uint64
	lastApplied uint64

	nextIndex  map[string]uint64
	matchIndex map[string]uint64
	inflight   map[string]bool

	electionDeadline time.Time
	lastHeard        time.Time // last valid contact from a leader (pre-vote lease)
	nextHeartbeat    time.Time
	campaigning      bool

	applyCh     chan ApplyMsg
	applyCond   *sync.Cond
	pendingSnap *ApplyMsg

	propCh  chan *proposal // group-commit queue, drained by proposeLoop
	stopCh  chan struct{}
	stopped bool
	wg      sync.WaitGroup
	rng     *rand.Rand
}

// NewNode recovers state from st and returns a stopped node; call Start.
// Committed commands and snapshots are delivered, in order, on the returned
// channel, which the caller MUST drain.
func NewNode(cfg Config, tr Transport, st Storage) (*Node, <-chan ApplyMsg, error) {
	cfg.defaults()
	p, err := st.Load()
	if err != nil {
		return nil, nil, fmt.Errorf("load state: %w", err)
	}
	n := &Node{
		cfg:         cfg,
		tr:          tr,
		st:          st,
		log:         cfg.Logger.With("node", cfg.ID),
		currentTerm: p.Term,
		votedFor:    p.VotedFor,
		entries:     append([]Entry{{Index: p.Snapshot.Index, Term: p.Snapshot.Term}}, p.Entries...),
		snapData:    p.Snapshot.Data,
		commitIndex: p.Snapshot.Index,
		lastApplied: p.Snapshot.Index,
		applyCh:     make(chan ApplyMsg, 64),
		propCh:      make(chan *proposal, 4096),
		stopCh:      make(chan struct{}),
		rng:         rand.New(rand.NewSource(time.Now().UnixNano() ^ int64(len(cfg.ID))*7919)),
	}
	n.applyCond = sync.NewCond(&n.mu)
	if p.Snapshot.Index > 0 {
		n.pendingSnap = &ApplyMsg{IsSnapshot: true, Snapshot: p.Snapshot.Data,
			SnapshotIndex: p.Snapshot.Index, SnapshotTerm: p.Snapshot.Term}
	}
	n.resetElectionTimer()
	return n, n.applyCh, nil
}

// Start launches the background goroutines.
func (n *Node) Start() {
	n.wg.Add(3)
	go n.tickLoop()
	go n.applyLoop()
	go n.proposeLoop()
}

// Stop shuts the node down and waits for its goroutines. It does not close
// the Storage.
func (n *Node) Stop() {
	n.mu.Lock()
	if n.stopped {
		n.mu.Unlock()
		return
	}
	n.stopped = true
	close(n.stopCh)
	n.applyCond.Broadcast()
	n.mu.Unlock()
	n.wg.Wait()
}

// ---- log helpers (n.mu held) ------------------------------------------------

func (n *Node) base() uint64      { return n.entries[0].Index }
func (n *Node) lastIndex() uint64 { return n.entries[len(n.entries)-1].Index }
func (n *Node) lastTerm() uint64  { return n.entries[len(n.entries)-1].Term }
func (n *Node) at(i uint64) *Entry {
	return &n.entries[i-n.base()]
}
func (n *Node) termAt(i uint64) uint64 { return n.at(i).Term }
func (n *Node) majority() int          { return (len(n.cfg.Peers)+1)/2 + 1 }

func (n *Node) must(err error, what string) {
	if err != nil {
		// Raft's safety depends on durability; continuing after a failed
		// write could violate it, so fail-stop.
		panic(fmt.Sprintf("raft %s: fatal storage error during %s: %v", n.cfg.ID, what, err))
	}
}

func (n *Node) persistHard() {
	if n.stopped { // a stopped node must never touch storage a restarted node now owns
		return
	}
	n.must(n.st.SetHardState(n.currentTerm, n.votedFor), "hard state")
}

func (n *Node) resetElectionTimer() {
	d := n.cfg.ElectionTimeoutMax - n.cfg.ElectionTimeoutMin
	n.electionDeadline = time.Now().Add(n.cfg.ElectionTimeoutMin + time.Duration(n.rng.Int63n(int64(d))))
}

// becomeFollower adopts term (if newer) and steps down. n.mu held.
func (n *Node) becomeFollower(term uint64) {
	if term > n.currentTerm {
		n.currentTerm = term
		n.votedFor = ""
		n.persistHard()
		n.leaderID = ""
	}
	if n.role != Follower {
		n.log.Info("stepping down", "term", n.currentTerm)
	}
	n.role = Follower
}

// ---- public API -------------------------------------------------------------

type proposal struct {
	data []byte
	hook func(index, term uint64)
	res  chan proposeResult
}

type proposeResult struct {
	index, term uint64
	ok          bool
}

// Propose appends cmd to the log if this node is the leader. It returns once
// the entry is durable in the local log; the command is committed when it
// appears on the apply channel. Concurrent proposals are group-committed:
// they share a single fsync and a single replication round.
func (n *Node) Propose(cmd []byte) (index, term uint64, isLeader bool) {
	return n.ProposeWith(cmd, nil)
}

// ProposeWith is Propose with a hook that runs with the node lock held,
// after the entry's index/term are assigned but before it can possibly be
// committed or applied. Services use it to register a waiter race-free. The
// hook must be fast and must not call back into the Node.
func (n *Node) ProposeWith(cmd []byte, hook func(index, term uint64)) (index, term uint64, isLeader bool) {
	n.mu.Lock()
	ok := n.role == Leader && !n.stopped
	n.mu.Unlock()
	if !ok {
		return 0, 0, false
	}
	p := &proposal{data: cmd, hook: hook, res: make(chan proposeResult, 1)}
	select {
	case n.propCh <- p:
	case <-n.stopCh:
		return 0, 0, false
	}
	select {
	case r := <-p.res:
		return r.index, r.term, r.ok
	case <-n.stopCh:
		return 0, 0, false
	}
}

func (n *Node) proposeLoop() {
	defer n.wg.Done()
	for {
		var batch []*proposal
		select {
		case p := <-n.propCh:
			batch = append(batch, p)
		case <-n.stopCh:
			return
		}
	drain:
		for len(batch) < 512 {
			select {
			case p := <-n.propCh:
				batch = append(batch, p)
			default:
				break drain
			}
		}
		n.mu.Lock()
		if n.role != Leader || n.stopped {
			n.mu.Unlock()
			for _, p := range batch {
				p.res <- proposeResult{}
			}
			continue
		}
		es := make([]Entry, len(batch))
		for i, p := range batch {
			es[i] = Entry{Index: n.lastIndex() + 1 + uint64(i), Term: n.currentTerm, Type: EntryNormal, Data: p.data}
			if p.hook != nil {
				p.hook(es[i].Index, es[i].Term)
			}
		}
		n.appendLocal(es...) // one fsync for the whole batch
		n.broadcastAppend()
		n.mu.Unlock()
		for i, p := range batch {
			p.res <- proposeResult{es[i].Index, es[i].Term, true}
		}
	}
}

func (n *Node) appendLocal(es ...Entry) {
	n.must(n.st.Append(es), "append")
	n.entries = append(n.entries, es...)
	if len(n.cfg.Peers) == 0 {
		n.advanceCommit()
	}
}

// Snapshot tells Raft that the service has captured its state through index,
// letting the log up to and including index be discarded.
func (n *Node) Snapshot(index uint64, data []byte) {
	n.mu.Lock()
	defer n.mu.Unlock()
	if index <= n.base() || index > n.lastApplied {
		return
	}
	snap := Snapshot{Index: index, Term: n.termAt(index), Data: data}
	rest := append([]Entry(nil), n.entries[index-n.base()+1:]...)
	n.must(n.st.SaveSnapshot(snap, rest), "snapshot")
	n.entries = append([]Entry{{Index: snap.Index, Term: snap.Term}}, rest...)
	n.snapData = data
	n.log.Info("compacted log", "snapshot_index", index, "remaining", len(rest))
}

// LogLen is the number of entries retained since the last snapshot; services
// use it to decide when to snapshot.
func (n *Node) LogLen() int {
	n.mu.Lock()
	defer n.mu.Unlock()
	return len(n.entries) - 1
}

func (n *Node) Status() Status {
	n.mu.Lock()
	defer n.mu.Unlock()
	return Status{ID: n.cfg.ID, Role: n.role.String(), Term: n.currentTerm, Leader: n.leaderID,
		CommitIndex: n.commitIndex, LastApplied: n.lastApplied, LastIndex: n.lastIndex(), SnapIndex: n.base()}
}

// Leader returns the believed leader ID ("" if unknown).
func (n *Node) Leader() string {
	n.mu.Lock()
	defer n.mu.Unlock()
	return n.leaderID
}

// ---- timers -----------------------------------------------------------------

func (n *Node) tickLoop() {
	defer n.wg.Done()
	t := time.NewTicker(10 * time.Millisecond)
	defer t.Stop()
	for {
		select {
		case <-n.stopCh:
			return
		case now := <-t.C:
			n.mu.Lock()
			switch {
			case n.role == Leader:
				if !now.Before(n.nextHeartbeat) {
					n.broadcastAppend()
				}
			case !now.Before(n.electionDeadline) && !n.campaigning:
				n.resetElectionTimer()
				n.campaigning = true
				go n.campaign()
			}
			n.mu.Unlock()
		}
	}
}

// ---- elections --------------------------------------------------------------

// campaign runs a pre-vote round and, if a majority would vote for us, a real
// election. Pre-vote stops a partitioned node from inflating terms and
// deposing a healthy leader when it rejoins.
func (n *Node) campaign() {
	defer func() { n.mu.Lock(); n.campaigning = false; n.mu.Unlock() }()

	if !n.runVote(true) {
		return
	}
	n.runVote(false)
}

// runVote returns true if a majority granted the (pre-)vote.
func (n *Node) runVote(pre bool) bool {
	n.mu.Lock()
	if n.role == Leader || n.stopped {
		n.mu.Unlock()
		return false
	}
	term := n.currentTerm + 1
	if !pre {
		n.role = Candidate
		n.currentTerm = term
		n.votedFor = n.cfg.ID
		n.leaderID = ""
		n.persistHard()
		n.log.Info("starting election", "term", term)
	}
	args := &RequestVoteArgs{Term: term, CandidateID: n.cfg.ID,
		LastLogIndex: n.lastIndex(), LastLogTerm: n.lastTerm(), PreVote: pre}
	need := n.majority()
	peers := n.cfg.Peers
	n.mu.Unlock()

	votes := 1
	if votes >= need {
		return n.finishVote(pre, term)
	}
	type res struct{ r *RequestVoteReply }
	ch := make(chan res, len(peers))
	for _, p := range peers {
		go func(p string) {
			ctx, cancel := context.WithTimeout(context.Background(), n.cfg.RPCTimeout)
			defer cancel()
			r, err := n.tr.RequestVote(ctx, p, args)
			if err != nil {
				ch <- res{}
				return
			}
			ch <- res{r}
		}(p)
	}
	for range peers {
		rr := <-ch
		if rr.r == nil {
			continue
		}
		n.mu.Lock()
		if rr.r.Term > n.currentTerm {
			n.becomeFollower(rr.r.Term)
			n.mu.Unlock()
			return false
		}
		stale := n.currentTerm != term-b2u(pre) || n.stopped || (!pre && n.role != Candidate)
		n.mu.Unlock()
		if stale {
			return false
		}
		if rr.r.VoteGranted {
			votes++
			if votes >= need {
				return n.finishVote(pre, term)
			}
		}
	}
	return false
}

func b2u(b bool) uint64 {
	if b {
		return 1
	}
	return 0
}

func (n *Node) finishVote(pre bool, term uint64) bool {
	if pre {
		return true
	}
	n.mu.Lock()
	defer n.mu.Unlock()
	if n.currentTerm != term || n.role != Candidate || n.stopped {
		return false
	}
	n.becomeLeader()
	return true
}

// becomeLeader: n.mu held.
func (n *Node) becomeLeader() {
	n.log.Info("became leader", "term", n.currentTerm)
	n.role = Leader
	n.leaderID = n.cfg.ID
	n.nextIndex = map[string]uint64{}
	n.matchIndex = map[string]uint64{}
	n.inflight = map[string]bool{}
	for _, p := range n.cfg.Peers {
		n.nextIndex[p] = n.lastIndex() + 1
		n.matchIndex[p] = 0
	}
	// No-op so entries from previous terms can be committed (§5.4.2).
	n.appendLocal(Entry{Index: n.lastIndex() + 1, Term: n.currentTerm, Type: EntryNoop})
	n.broadcastAppend()
}

func (n *Node) HandleRequestVote(a *RequestVoteArgs) *RequestVoteReply {
	n.mu.Lock()
	defer n.mu.Unlock()
	if n.stopped {
		return &RequestVoteReply{}
	}
	upToDate := a.LastLogTerm > n.lastTerm() ||
		(a.LastLogTerm == n.lastTerm() && a.LastLogIndex >= n.lastIndex())

	if a.PreVote {
		// Would we vote for this candidate? No state is changed. Refuse while
		// a live leader is in contact (leader stickiness).
		heard := time.Since(n.lastHeard) < n.cfg.ElectionTimeoutMin
		granted := a.Term > n.currentTerm && upToDate && !heard && n.role != Leader
		return &RequestVoteReply{Term: n.currentTerm, VoteGranted: granted}
	}
	if a.Term < n.currentTerm {
		return &RequestVoteReply{Term: n.currentTerm}
	}
	if a.Term > n.currentTerm {
		n.becomeFollower(a.Term)
	}
	if (n.votedFor == "" || n.votedFor == a.CandidateID) && upToDate {
		n.votedFor = a.CandidateID
		n.persistHard()
		n.resetElectionTimer()
		return &RequestVoteReply{Term: n.currentTerm, VoteGranted: true}
	}
	return &RequestVoteReply{Term: n.currentTerm}
}

// ---- replication (leader) ---------------------------------------------------

// broadcastAppend: n.mu held.
func (n *Node) broadcastAppend() {
	n.nextHeartbeat = time.Now().Add(n.cfg.HeartbeatInterval)
	for _, p := range n.cfg.Peers {
		if !n.inflight[p] {
			n.inflight[p] = true
			go n.replicate(p, n.currentTerm)
		}
	}
}

// replicate drives one follower until it is caught up. At most one runs per
// follower, so slow peers never cause goroutine pile-up.
func (n *Node) replicate(peer string, term uint64) {
	for {
		again, ok := n.replicateOnce(peer, term)
		if !ok {
			return
		}
		if !again {
			n.mu.Lock()
			if n.role == Leader && n.currentTerm == term {
				if n.nextIndex[peer] <= n.lastIndex() { // appended while we were deciding to stop
					n.mu.Unlock()
					continue
				}
				n.inflight[peer] = false
			}
			n.mu.Unlock()
			return
		}
	}
}

// replicateOnce sends one RPC. ok=false means stop (leadership lost or the
// RPC failed; inflight is cleared). again=true means more entries remain.
func (n *Node) replicateOnce(peer string, term uint64) (again, ok bool) {
	n.mu.Lock()
	if n.role != Leader || n.currentTerm != term || n.stopped {
		n.mu.Unlock()
		return false, false
	}
	next := n.nextIndex[peer]
	var (
		ae   *AppendEntriesArgs
		snap *InstallSnapshotArgs
	)
	if next <= n.base() {
		snap = &InstallSnapshotArgs{Term: term, LeaderID: n.cfg.ID,
			LastIncludedIndex: n.base(), LastIncludedTerm: n.entries[0].Term, Data: n.snapData}
	} else {
		hi := n.lastIndex()
		if max := next + uint64(n.cfg.MaxEntriesPerRPC) - 1; hi > max {
			hi = max
		}
		var es []Entry
		if hi >= next {
			es = append(es, n.entries[next-n.base():hi-n.base()+1]...)
		}
		ae = &AppendEntriesArgs{Term: term, LeaderID: n.cfg.ID, PrevLogIndex: next - 1,
			PrevLogTerm: n.termAt(next - 1), Entries: es, LeaderCommit: n.commitIndex}
	}
	n.mu.Unlock()

	ctx, cancel := context.WithTimeout(context.Background(), n.cfg.RPCTimeout)
	defer cancel()

	if snap != nil {
		r, err := n.tr.InstallSnapshot(ctx, peer, snap)
		n.mu.Lock()
		defer n.mu.Unlock()
		if err != nil || n.role != Leader || n.currentTerm != term {
			n.failInflight(peer, term)
			return false, false
		}
		if r.Term > n.currentTerm {
			n.becomeFollower(r.Term)
			return false, false
		}
		if snap.LastIncludedIndex > n.matchIndex[peer] {
			n.matchIndex[peer] = snap.LastIncludedIndex
		}
		n.nextIndex[peer] = n.matchIndex[peer] + 1
		return true, true
	}

	r, err := n.tr.AppendEntries(ctx, peer, ae)
	n.mu.Lock()
	defer n.mu.Unlock()
	if err != nil || n.role != Leader || n.currentTerm != term {
		n.failInflight(peer, term)
		return false, false
	}
	if r.Term > n.currentTerm {
		n.becomeFollower(r.Term)
		return false, false
	}
	if r.Success {
		m := ae.PrevLogIndex + uint64(len(ae.Entries))
		if m > n.matchIndex[peer] {
			n.matchIndex[peer] = m
		}
		if n.nextIndex[peer] < n.matchIndex[peer]+1 {
			n.nextIndex[peer] = n.matchIndex[peer] + 1
		}
		n.advanceCommit()
		return n.nextIndex[peer] <= n.lastIndex(), true
	}
	// Rejected: back up using the follower's conflict hint.
	if n.nextIndex[peer] == ae.PrevLogIndex+1 { // ignore stale replies
		ni := r.ConflictIndex
		if r.ConflictTerm != 0 {
			for i := n.lastIndex(); i > n.base(); i-- {
				if n.termAt(i) == r.ConflictTerm {
					ni = i + 1
					break
				}
			}
		}
		if ni < 1 {
			ni = 1
		}
		n.nextIndex[peer] = ni
	}
	return true, true
}

func (n *Node) failInflight(peer string, term uint64) {
	if n.role == Leader && n.currentTerm == term {
		n.inflight[peer] = false
	}
}

// advanceCommit moves commitIndex forward when a majority has replicated an
// entry from the CURRENT term. n.mu held.
func (n *Node) advanceCommit() {
	for idx := n.lastIndex(); idx > n.commitIndex; idx-- {
		if n.termAt(idx) != n.currentTerm {
			break
		}
		count := 1
		for _, p := range n.cfg.Peers {
			if n.matchIndex[p] >= idx {
				count++
			}
		}
		if count >= n.majority() {
			n.commitIndex = idx
			n.applyCond.Broadcast()
			return
		}
	}
}

// ---- replication (follower) -------------------------------------------------

func (n *Node) HandleAppendEntries(a *AppendEntriesArgs) *AppendEntriesReply {
	n.mu.Lock()
	defer n.mu.Unlock()
	if n.stopped {
		return &AppendEntriesReply{}
	}
	if a.Term < n.currentTerm {
		return &AppendEntriesReply{Term: n.currentTerm}
	}
	if a.Term > n.currentTerm || n.role != Follower {
		n.becomeFollower(a.Term)
	}
	n.leaderID = a.LeaderID
	n.lastHeard = time.Now()
	n.resetElectionTimer()

	prevIdx, prevTerm, es := a.PrevLogIndex, a.PrevLogTerm, a.Entries
	// If prev falls inside our snapshot those entries are committed and
	// identical to the leader's; skip ahead.
	if prevIdx < n.base() {
		skip := n.base() - prevIdx
		if uint64(len(es)) <= skip {
			es = nil
		} else {
			es = es[skip:]
		}
		prevIdx, prevTerm = n.base(), n.entries[0].Term
		if len(a.Entries) == 0 || uint64(len(a.Entries)) <= skip {
			// Nothing new beyond our snapshot; still honor leader commit below.
			n.followerCommit(a.LeaderCommit, prevIdx)
			return &AppendEntriesReply{Term: n.currentTerm, Success: true}
		}
	}
	if prevIdx > n.lastIndex() {
		return &AppendEntriesReply{Term: n.currentTerm, ConflictIndex: n.lastIndex() + 1}
	}
	if t := n.termAt(prevIdx); t != prevTerm {
		ci := prevIdx
		for ci-1 > n.base() && n.termAt(ci-1) == t {
			ci--
		}
		return &AppendEntriesReply{Term: n.currentTerm, ConflictTerm: t, ConflictIndex: ci}
	}

	var fresh []Entry
	for i, e := range es {
		if e.Index <= n.lastIndex() {
			if n.termAt(e.Index) == e.Term {
				continue
			}
			n.must(n.st.TruncateFrom(e.Index), "truncate")
			n.entries = n.entries[:e.Index-n.base()]
		}
		fresh = es[i:]
		break
	}
	if len(fresh) > 0 {
		n.must(n.st.Append(fresh), "append")
		n.entries = append(n.entries, fresh...)
	}
	n.followerCommit(a.LeaderCommit, prevIdx+uint64(len(es)))
	return &AppendEntriesReply{Term: n.currentTerm, Success: true}
}

func (n *Node) followerCommit(leaderCommit, lastNew uint64) {
	if leaderCommit > n.commitIndex {
		c := leaderCommit
		if lastNew < c {
			c = lastNew
		}
		if c > n.commitIndex {
			n.commitIndex = c
			n.applyCond.Broadcast()
		}
	}
}

func (n *Node) HandleInstallSnapshot(a *InstallSnapshotArgs) *InstallSnapshotReply {
	n.mu.Lock()
	defer n.mu.Unlock()
	if n.stopped {
		return &InstallSnapshotReply{}
	}
	if a.Term < n.currentTerm {
		return &InstallSnapshotReply{Term: n.currentTerm}
	}
	if a.Term > n.currentTerm || n.role != Follower {
		n.becomeFollower(a.Term)
	}
	n.leaderID = a.LeaderID
	n.lastHeard = time.Now()
	n.resetElectionTimer()

	if a.LastIncludedIndex <= n.commitIndex {
		return &InstallSnapshotReply{Term: n.currentTerm} // we are already ahead
	}
	var rest []Entry
	if a.LastIncludedIndex < n.lastIndex() && n.termAt(a.LastIncludedIndex) == a.LastIncludedTerm {
		rest = append(rest, n.entries[a.LastIncludedIndex-n.base()+1:]...)
	}
	snap := Snapshot{Index: a.LastIncludedIndex, Term: a.LastIncludedTerm, Data: a.Data}
	n.must(n.st.SaveSnapshot(snap, rest), "install snapshot")
	n.entries = append([]Entry{{Index: snap.Index, Term: snap.Term}}, rest...)
	n.snapData = a.Data
	n.commitIndex = snap.Index
	n.pendingSnap = &ApplyMsg{IsSnapshot: true, Snapshot: a.Data,
		SnapshotIndex: snap.Index, SnapshotTerm: snap.Term}
	n.applyCond.Broadcast()
	return &InstallSnapshotReply{Term: n.currentTerm}
}

// ---- apply ------------------------------------------------------------------

// applyLoop is the only writer to applyCh, which keeps delivery strictly
// ordered: a pending snapshot always precedes subsequent entries.
func (n *Node) applyLoop() {
	defer n.wg.Done()
	defer close(n.applyCh)
	n.mu.Lock()
	defer n.mu.Unlock()
	for {
		switch {
		case n.stopped:
			return
		case n.pendingSnap != nil:
			m := *n.pendingSnap
			n.pendingSnap = nil
			n.mu.Unlock()
			ok := n.deliver(m)
			n.mu.Lock()
			if !ok {
				return
			}
			n.lastApplied = m.SnapshotIndex
		case n.lastApplied < n.commitIndex:
			lo, hi := n.lastApplied+1, n.commitIndex
			batch := append([]Entry(nil), n.entries[lo-n.base():hi-n.base()+1]...)
			n.mu.Unlock()
			ok := true
			for _, e := range batch {
				if e.Type != EntryNormal {
					continue
				}
				if ok = n.deliver(ApplyMsg{Index: e.Index, Term: e.Term, Command: e.Data}); !ok {
					break
				}
			}
			n.mu.Lock()
			if !ok {
				return
			}
			if hi > n.lastApplied {
				n.lastApplied = hi
			}
		default:
			n.applyCond.Wait()
		}
	}
}

func (n *Node) deliver(m ApplyMsg) bool {
	select {
	case n.applyCh <- m:
		return true
	case <-n.stopCh:
		return false
	}
}
