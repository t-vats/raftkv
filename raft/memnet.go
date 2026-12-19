package raft

import (
	"context"
	"errors"
	"math/rand"
	"sync"
	"time"
)

var ErrUnreachable = errors.New("raft: peer unreachable")

// MemNetwork is an in-process network with fault injection: crashed nodes,
// network partitions, one-way link cuts, random message loss and latency.
// It is what makes the consensus tests deterministic enough to be useful.
type MemNetwork struct {
	mu       sync.Mutex
	handlers map[string]Handler
	cut      map[[2]string]bool // directed: from -> to
	dropProb float64
	maxDelay time.Duration
	rng      *rand.Rand
}

func NewMemNetwork() *MemNetwork {
	return &MemNetwork{
		handlers: map[string]Handler{},
		cut:      map[[2]string]bool{},
		rng:      rand.New(rand.NewSource(time.Now().UnixNano())),
	}
}

// Register attaches (or replaces) the handler for id; Unregister simulates a crash.
func (m *MemNetwork) Register(id string, h Handler) { m.mu.Lock(); m.handlers[id] = h; m.mu.Unlock() }
func (m *MemNetwork) Unregister(id string)          { m.mu.Lock(); delete(m.handlers, id); m.mu.Unlock() }

// SetUnreliable makes every message drop with probability p and be delayed by up to maxDelay.
func (m *MemNetwork) SetUnreliable(p float64, maxDelay time.Duration) {
	m.mu.Lock()
	m.dropProb, m.maxDelay = p, maxDelay
	m.mu.Unlock()
}

// Isolate cuts all links to and from id; Heal restores them.
func (m *MemNetwork) Isolate(id string, all []string) {
	m.mu.Lock()
	defer m.mu.Unlock()
	for _, o := range all {
		if o != id {
			m.cut[[2]string{id, o}] = true
			m.cut[[2]string{o, id}] = true
		}
	}
}

// Partition splits the cluster into the given groups; cross-group traffic is dropped.
func (m *MemNetwork) Partition(groups ...[]string) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.cut = map[[2]string]bool{}
	for i, g := range groups {
		for j, h := range groups {
			if i == j {
				continue
			}
			for _, a := range g {
				for _, b := range h {
					m.cut[[2]string{a, b}] = true
				}
			}
		}
	}
}

func (m *MemNetwork) Heal() { m.mu.Lock(); m.cut = map[[2]string]bool{}; m.mu.Unlock() }

// Transport returns the sending endpoint for node `from`.
func (m *MemNetwork) Transport(from string) Transport { return &memTransport{m, from} }

type memTransport struct {
	net  *MemNetwork
	from string
}

// route resolves the destination handler, applying faults. It returns
// ErrUnreachable for dropped/blocked messages.
func (t *memTransport) route(ctx context.Context, to string) (Handler, error) {
	m := t.net
	m.mu.Lock()
	h, ok := m.handlers[to]
	blocked := m.cut[[2]string{t.from, to}]
	drop := m.dropProb > 0 && m.rng.Float64() < m.dropProb
	var delay time.Duration
	if m.maxDelay > 0 {
		delay = time.Duration(m.rng.Int63n(int64(m.maxDelay)))
	}
	m.mu.Unlock()
	if !ok || blocked || drop {
		// Mimic a timeout-ish failure without actually waiting the full RPC timeout.
		select {
		case <-time.After(5 * time.Millisecond):
		case <-ctx.Done():
		}
		return nil, ErrUnreachable
	}
	if delay > 0 {
		select {
		case <-time.After(delay):
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
	return h, nil
}

// reply-path check: a partition created mid-RPC also loses the response.
func (t *memTransport) replyOK(to string) bool {
	t.net.mu.Lock()
	defer t.net.mu.Unlock()
	return !t.net.cut[[2]string{to, t.from}]
}

func (t *memTransport) RequestVote(ctx context.Context, to string, a *RequestVoteArgs) (*RequestVoteReply, error) {
	h, err := t.route(ctx, to)
	if err != nil {
		return nil, err
	}
	cp := *a
	r := h.HandleRequestVote(&cp)
	if !t.replyOK(to) {
		return nil, ErrUnreachable
	}
	return r, nil
}

func (t *memTransport) AppendEntries(ctx context.Context, to string, a *AppendEntriesArgs) (*AppendEntriesReply, error) {
	h, err := t.route(ctx, to)
	if err != nil {
		return nil, err
	}
	cp := *a
	cp.Entries = append([]Entry(nil), a.Entries...)
	r := h.HandleAppendEntries(&cp)
	if !t.replyOK(to) {
		return nil, ErrUnreachable
	}
	return r, nil
}

func (t *memTransport) InstallSnapshot(ctx context.Context, to string, a *InstallSnapshotArgs) (*InstallSnapshotReply, error) {
	h, err := t.route(ctx, to)
	if err != nil {
		return nil, err
	}
	cp := *a
	r := h.HandleInstallSnapshot(&cp)
	if !t.replyOK(to) {
		return nil, ErrUnreachable
	}
	return r, nil
}
