package raft

import (
	"fmt"
	"sync"
	"testing"
	"time"
)

// cluster is a test harness: n nodes on a MemNetwork, with per-node durable
// storage that survives simulated crashes, and a safety checker that verifies
// every node applies identical commands at identical indexes.
type cluster struct {
	t     *testing.T
	net   *MemNetwork
	ids   []string
	mu    sync.Mutex
	nodes map[string]*Node
	store map[string]*MemStorage
	// applied[id][index] = command
	applied map[string]map[uint64]string
	// snapshots[id] = last snapshot index installed/taken
	snapAt map[string]uint64
	// snapEvery > 0 makes each node snapshot every snapEvery applied entries.
	snapEvery uint64
	failed    bool
}

func newCluster(t *testing.T, n int, snapEvery uint64) *cluster {
	c := &cluster{t: t, net: NewMemNetwork(), nodes: map[string]*Node{}, store: map[string]*MemStorage{},
		applied: map[string]map[uint64]string{}, snapAt: map[string]uint64{}, snapEvery: snapEvery}
	for i := 0; i < n; i++ {
		c.ids = append(c.ids, fmt.Sprintf("n%d", i))
	}
	for _, id := range c.ids {
		c.store[id] = NewMemStorage()
		c.applied[id] = map[uint64]string{}
		c.start(id)
	}
	t.Cleanup(c.shutdown)
	return c
}

func (c *cluster) start(id string) {
	var peers []string
	for _, o := range c.ids {
		if o != id {
			peers = append(peers, o)
		}
	}
	n, ch, err := NewNode(Config{ID: id, Peers: peers, HeartbeatInterval: 25 * time.Millisecond,
		ElectionTimeoutMin: 150 * time.Millisecond, ElectionTimeoutMax: 300 * time.Millisecond,
		RPCTimeout: 200 * time.Millisecond}, c.net.Transport(id), c.store[id])
	if err != nil {
		c.t.Fatal(err)
	}
	c.mu.Lock()
	c.nodes[id] = n
	c.mu.Unlock()
	c.net.Register(id, n)
	n.Start()
	go c.consume(id, n, ch)
}

// consume mimics a state machine: it records applies, validates agreement
// across nodes and optionally takes snapshots.
func (c *cluster) consume(id string, n *Node, ch <-chan ApplyMsg) {
	for m := range ch {
		c.mu.Lock()
		if m.IsSnapshot {
			// Snapshot payload is "the full applied map up to index", encoded trivially.
			for i := range c.applied[id] {
				if i <= m.SnapshotIndex {
					delete(c.applied[id], i)
				}
			}
			c.snapAt[id] = m.SnapshotIndex
			c.mu.Unlock()
			continue
		}
		cmd := string(m.Command)
		for other, log := range c.applied {
			if v, ok := log[m.Index]; ok && v != cmd && !c.failed {
				c.failed = true
				c.t.Errorf("SAFETY VIOLATION: index %d: %s applied %q but %s applied %q", m.Index, id, cmd, other, v)
			}
		}
		c.applied[id][m.Index] = cmd
		take := c.snapEvery > 0 && m.Index%c.snapEvery == 0
		c.mu.Unlock()
		if take {
			n.Snapshot(m.Index, []byte(fmt.Sprintf("snap@%d", m.Index)))
		}
	}
}

func (c *cluster) shutdown() {
	for _, id := range c.ids {
		c.crash(id)
	}
}

func (c *cluster) crash(id string) {
	c.net.Unregister(id)
	c.mu.Lock()
	n := c.nodes[id]
	delete(c.nodes, id)
	c.mu.Unlock()
	if n != nil {
		n.Stop()
	}
}

func (c *cluster) restart(id string) {
	c.mu.Lock()
	c.applied[id] = map[uint64]string{} // volatile state machine is lost
	c.mu.Unlock()
	c.start(id)
}

func (c *cluster) live() []*Node {
	c.mu.Lock()
	defer c.mu.Unlock()
	var out []*Node
	for _, id := range c.ids {
		if n := c.nodes[id]; n != nil {
			out = append(out, n)
		}
	}
	return out
}

// leader waits for exactly one leader among reachable nodes.
func (c *cluster) leader(among ...string) *Node {
	c.t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		var leaders []*Node
		terms := map[uint64]int{}
		for _, n := range c.live() {
			if len(among) > 0 && !contains(among, n.cfg.ID) {
				continue
			}
			if s := n.Status(); s.Role == "leader" {
				leaders = append(leaders, n)
				terms[s.Term]++
			}
		}
		for _, k := range terms {
			if k > 1 {
				c.t.Fatalf("two leaders in the same term")
			}
		}
		if len(leaders) == 1 {
			return leaders[0]
		}
		time.Sleep(20 * time.Millisecond)
	}
	c.t.Fatalf("no unique leader elected")
	return nil
}

func contains(s []string, x string) bool {
	for _, v := range s {
		if v == x {
			return true
		}
	}
	return false
}

// submit proposes cmd via whichever node is leader and waits until at least
// `want` nodes have applied it. Returns the index.
func (c *cluster) submit(cmd string, want int) uint64 {
	c.t.Helper()
	deadline := time.Now().Add(8 * time.Second)
	for time.Now().Before(deadline) {
		for _, n := range c.live() {
			idx, _, ok := n.Propose([]byte(cmd))
			if !ok {
				continue
			}
			// wait for commit on `want` nodes (or leadership change → retry)
			for end := time.Now().Add(2 * time.Second); time.Now().Before(end); time.Sleep(10 * time.Millisecond) {
				if c.countApplied(idx, cmd) >= want {
					return idx
				}
			}
		}
		time.Sleep(30 * time.Millisecond)
	}
	c.t.Fatalf("command %q not committed on %d nodes", cmd, want)
	return 0
}

func (c *cluster) countApplied(idx uint64, cmd string) int {
	c.mu.Lock()
	defer c.mu.Unlock()
	k := 0
	for _, log := range c.applied {
		if v, ok := log[idx]; ok && v == cmd {
			k++
		}
	}
	return k
}

func (c *cluster) waitApplied(id string, idx uint64, cmd string) {
	c.t.Helper()
	for end := time.Now().Add(5 * time.Second); time.Now().Before(end); time.Sleep(10 * time.Millisecond) {
		c.mu.Lock()
		v, ok := c.applied[id][idx]
		snap := c.snapAt[id]
		c.mu.Unlock()
		if (ok && v == cmd) || snap >= idx {
			return
		}
	}
	c.t.Fatalf("%s never applied %q at %d", id, cmd, idx)
}
