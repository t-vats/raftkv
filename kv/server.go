// Package kv is a linearizable, fault-tolerant key-value service replicated
// with the raft package. Every operation — including reads — is committed
// through the Raft log, and client sessions give exactly-once semantics.
package kv

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"sync"
	"sync/atomic"
	"time"

	"github.com/YOUR_GITHUB_USERNAME/raftkv/raft"
)

type Op string

const (
	OpGet    Op = "get"
	OpPut    Op = "put"
	OpDelete Op = "delete"
	OpAppend Op = "append"
	OpCAS    Op = "cas" // put Value iff current value == *Expect (nil Expect: key must not exist)
)

// Command is the replicated log payload.
type Command struct {
	Op       Op      `json:"op"`
	Key      string  `json:"key"`
	Value    string  `json:"value,omitempty"`
	Expect   *string `json:"expect,omitempty"`
	ClientID string  `json:"client_id,omitempty"`
	Seq      uint64  `json:"seq,omitempty"`
}

// Result is what a committed command returns to its caller.
type Result struct {
	Value string `json:"value"`
	Found bool   `json:"found"` // key existed (get/delete) or CAS succeeded
}

var (
	ErrNotLeader     = errors.New("kv: not the leader")
	ErrLeaderChanged = errors.New("kv: leadership changed before commit")
	ErrTimeout       = errors.New("kv: timed out waiting for commit")
	ErrStaleRequest  = errors.New("kv: stale client sequence number")
	ErrStopped       = errors.New("kv: server stopped")
)

// Options configures a Server.
type Options struct {
	// SnapshotThreshold triggers log compaction once the Raft log holds more
	// than this many entries. 0 disables snapshots.
	SnapshotThreshold int
	// RequestTimeout bounds how long a request waits for its commit (default 3s).
	RequestTimeout time.Duration
}

type session struct {
	Seq    uint64 `json:"seq"`
	Result Result `json:"result"`
}

type waiter struct {
	term uint64
	ch   chan outcome
}

type outcome struct {
	res Result
	err error
}

// Metrics are monotonically increasing counters.
type Metrics struct {
	Requests, Applied, Snapshots, Redirects, Timeouts, Deduped atomic.Uint64
}

// Server is one replica of the KV state machine.
type Server struct {
	node *raft.Node
	opt  Options

	mu       sync.Mutex
	data     map[string]string
	sessions map[string]session
	waiters  map[uint64]*waiter
	stopped  bool

	Metrics Metrics
	done    chan struct{}
}

// NewServer wraps node and starts consuming its apply channel.
func NewServer(node *raft.Node, applyCh <-chan raft.ApplyMsg, opt Options) *Server {
	if opt.RequestTimeout == 0 {
		opt.RequestTimeout = 3 * time.Second
	}
	s := &Server{node: node, opt: opt, data: map[string]string{}, sessions: map[string]session{},
		waiters: map[uint64]*waiter{}, done: make(chan struct{})}
	go s.applyLoop(applyCh)
	return s
}

// Node exposes the underlying Raft node (status, leader hints).
func (s *Server) Node() *raft.Node { return s.node }

// Wait blocks until the apply loop exits (after the node stops).
func (s *Server) Wait() { <-s.done }

// Do replicates cmd and blocks until it has been applied (or fails).
func (s *Server) Do(ctx context.Context, cmd Command) (Result, error) {
	s.Metrics.Requests.Add(1)
	b, _ := json.Marshal(cmd)

	s.mu.Lock()
	stopped := s.stopped
	s.mu.Unlock()
	if stopped {
		return Result{}, ErrStopped
	}
	w := &waiter{ch: make(chan outcome, 1)}
	var idx uint64
	// The hook registers the waiter while Raft still holds its lock, so the
	// apply loop cannot deliver this index before the waiter exists — without
	// serializing proposals behind s.mu (which would defeat group commit).
	idx, _, ok := s.node.ProposeWith(b, func(i, term uint64) {
		w.term = term
		s.mu.Lock()
		if old := s.waiters[i]; old != nil { // superseded entry at the same index
			old.ch <- outcome{err: ErrLeaderChanged}
		}
		s.waiters[i] = w
		s.mu.Unlock()
	})
	if !ok {
		return Result{}, ErrNotLeader
	}

	t := time.NewTimer(s.opt.RequestTimeout)
	defer t.Stop()
	select {
	case o := <-w.ch:
		return o.res, o.err
	case <-t.C:
		s.Metrics.Timeouts.Add(1)
	case <-ctx.Done():
	}
	s.mu.Lock()
	if s.waiters[idx] == w {
		delete(s.waiters, idx)
	}
	s.mu.Unlock()
	if ctx.Err() != nil {
		return Result{}, ctx.Err()
	}
	return Result{}, ErrTimeout
}

// StaleGet reads this replica's local state without consulting the leader. It
// is fast but may return stale data; it is NOT linearizable.
func (s *Server) StaleGet(key string) (string, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	v, ok := s.data[key]
	return v, ok
}

func (s *Server) applyLoop(ch <-chan raft.ApplyMsg) {
	defer close(s.done)
	for m := range ch {
		if m.IsSnapshot {
			s.restore(m.Snapshot)
			continue
		}
		var cmd Command
		if err := json.Unmarshal(m.Command, &cmd); err != nil {
			continue // corrupt command: deterministic skip on every replica
		}
		s.mu.Lock()
		res, err := s.apply(cmd)
		s.Metrics.Applied.Add(1)
		if w := s.waiters[m.Index]; w != nil {
			delete(s.waiters, m.Index)
			if w.term != m.Term {
				err = ErrLeaderChanged // a different entry won this index
			}
			w.ch <- outcome{res, err}
		}
		s.mu.Unlock()

		if s.opt.SnapshotThreshold > 0 && s.node.LogLen() > s.opt.SnapshotThreshold {
			s.mu.Lock()
			data := s.encode()
			s.mu.Unlock()
			s.node.Snapshot(m.Index, data)
			s.Metrics.Snapshots.Add(1)
		}
	}
	s.mu.Lock()
	s.stopped = true
	for i, w := range s.waiters {
		w.ch <- outcome{err: ErrStopped}
		delete(s.waiters, i)
	}
	s.mu.Unlock()
}

// apply executes cmd against the state machine. s.mu held. Deterministic.
func (s *Server) apply(cmd Command) (Result, error) {
	if cmd.ClientID != "" && cmd.Op != OpGet {
		if sess, ok := s.sessions[cmd.ClientID]; ok {
			if cmd.Seq == sess.Seq {
				s.Metrics.Deduped.Add(1)
				return sess.Result, nil // retry of an already-applied request
			}
			if cmd.Seq < sess.Seq {
				return Result{}, ErrStaleRequest
			}
		}
	}
	var res Result
	cur, exists := s.data[cmd.Key]
	switch cmd.Op {
	case OpGet:
		res = Result{Value: cur, Found: exists}
	case OpPut:
		s.data[cmd.Key] = cmd.Value
	case OpDelete:
		delete(s.data, cmd.Key)
		res.Found = exists
	case OpAppend:
		s.data[cmd.Key] = cur + cmd.Value
		res.Value = s.data[cmd.Key]
	case OpCAS:
		if (cmd.Expect == nil && !exists) || (cmd.Expect != nil && exists && cur == *cmd.Expect) {
			s.data[cmd.Key] = cmd.Value
			res.Found = true
			res.Value = cmd.Value
		} else {
			res.Value = cur // report current value so callers can retry
		}
	}
	if cmd.ClientID != "" && cmd.Op != OpGet {
		s.sessions[cmd.ClientID] = session{Seq: cmd.Seq, Result: res}
	}
	return res, nil
}

type snapshotState struct {
	Data     map[string]string  `json:"data"`
	Sessions map[string]session `json:"sessions"`
}

func (s *Server) encode() []byte {
	var buf bytes.Buffer
	_ = json.NewEncoder(&buf).Encode(snapshotState{s.data, s.sessions})
	return buf.Bytes()
}

func (s *Server) restore(b []byte) {
	var st snapshotState
	if err := json.Unmarshal(b, &st); err != nil {
		panic("kv: corrupt snapshot: " + err.Error())
	}
	if st.Data == nil {
		st.Data = map[string]string{}
	}
	if st.Sessions == nil {
		st.Sessions = map[string]session{}
	}
	s.mu.Lock()
	s.data, s.sessions = st.Data, st.Sessions
	s.mu.Unlock()
}

// Size returns the number of keys (for status/metrics).
func (s *Server) Size() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return len(s.data)
}
