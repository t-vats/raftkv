package kv_test

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/YOUR_GITHUB_USERNAME/raftkv/kv"
	"github.com/YOUR_GITHUB_USERNAME/raftkv/kv/client"
	"github.com/YOUR_GITHUB_USERNAME/raftkv/raft"
)

// testCluster runs n full replicas (Raft + KV + HTTP) in-process on a
// fault-injecting MemNetwork. Clients talk to them over real HTTP.
type testCluster struct {
	t      *testing.T
	net    *raft.MemNetwork
	ids    []string
	snap   int
	stores map[string]*raft.MemStorage
	https  map[string]*httptest.Server
	mu     sync.Mutex
	nodes  map[string]*raft.Node
	srvs   map[string]*kv.Server
	hs     map[string]*swapHandler
}

type swapHandler struct {
	mu sync.RWMutex
	h  http.Handler
}

func (s *swapHandler) set(h http.Handler) { s.mu.Lock(); s.h = h; s.mu.Unlock() }
func (s *swapHandler) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	s.mu.RLock()
	h := s.h
	s.mu.RUnlock()
	if h == nil {
		http.Error(w, "down", http.StatusServiceUnavailable)
		return
	}
	h.ServeHTTP(w, r)
}

func newTestCluster(t *testing.T, n, snapThreshold int) *testCluster {
	c := &testCluster{t: t, net: raft.NewMemNetwork(), snap: snapThreshold,
		stores: map[string]*raft.MemStorage{}, https: map[string]*httptest.Server{},
		nodes: map[string]*raft.Node{}, srvs: map[string]*kv.Server{}, hs: map[string]*swapHandler{}}
	for i := 0; i < n; i++ {
		id := fmt.Sprintf("n%d", i)
		c.ids = append(c.ids, id)
		c.stores[id] = raft.NewMemStorage()
		c.hs[id] = &swapHandler{}
		c.https[id] = httptest.NewServer(c.hs[id])
	}
	for _, id := range c.ids {
		c.start(id)
	}
	t.Cleanup(func() {
		for _, id := range c.ids {
			c.stop(id)
			c.https[id].Close()
		}
	})
	return c
}

func (c *testCluster) peers() []kv.Peer {
	var ps []kv.Peer
	for _, id := range c.ids {
		ps = append(ps, kv.Peer{ID: id, HTTPAddr: c.https[id].Listener.Addr().String()})
	}
	return ps
}

func (c *testCluster) addrs() []string {
	var a []string
	for _, id := range c.ids {
		a = append(a, c.https[id].Listener.Addr().String())
	}
	return a
}

func (c *testCluster) start(id string) {
	var peers []string
	for _, o := range c.ids {
		if o != id {
			peers = append(peers, o)
		}
	}
	node, ch, err := raft.NewNode(raft.Config{ID: id, Peers: peers, HeartbeatInterval: 25 * time.Millisecond,
		ElectionTimeoutMin: 150 * time.Millisecond, ElectionTimeoutMax: 300 * time.Millisecond,
		RPCTimeout: 200 * time.Millisecond}, c.net.Transport(id), c.stores[id])
	if err != nil {
		c.t.Fatal(err)
	}
	srv := kv.NewServer(node, ch, kv.Options{SnapshotThreshold: c.snap, RequestTimeout: 2 * time.Second})
	c.mu.Lock()
	c.nodes[id], c.srvs[id] = node, srv
	c.mu.Unlock()
	c.net.Register(id, node)
	node.Start()
	c.hs[id].set(kv.NewAPI(srv, c.peers()))
}

func (c *testCluster) stop(id string) {
	c.net.Unregister(id)
	c.hs[id].set(nil)
	c.mu.Lock()
	n, s := c.nodes[id], c.srvs[id]
	delete(c.nodes, id)
	delete(c.srvs, id)
	c.mu.Unlock()
	if n != nil {
		n.Stop()
		s.Wait()
	}
}

func (c *testCluster) leaderID() string {
	for end := time.Now().Add(5 * time.Second); time.Now().Before(end); time.Sleep(20 * time.Millisecond) {
		c.mu.Lock()
		for id, n := range c.nodes {
			if n.Status().Role == "leader" {
				c.mu.Unlock()
				return id
			}
		}
		c.mu.Unlock()
	}
	c.t.Fatal("no leader")
	return ""
}

func TestBasicOperations(t *testing.T) {
	c := newTestCluster(t, 3, 0)
	cl := client.New(c.addrs()...)

	if _, err := cl.Get("missing"); err != client.ErrNotFound {
		t.Fatalf("want ErrNotFound, got %v", err)
	}
	if err := cl.Put("a/b c", "1"); err != nil {
		t.Fatal(err)
	}
	if v, _ := cl.Get("a/b c"); v != "1" {
		t.Fatalf("got %q", v)
	}
	if v, _ := cl.Append("log", "x"); v != "x" {
		t.Fatalf("append got %q", v)
	}
	if v, _ := cl.Append("log", "y"); v != "xy" {
		t.Fatalf("append got %q", v)
	}
	if err := cl.PutIfAbsent("a/b c", "2"); err == nil {
		t.Fatal("PutIfAbsent should conflict")
	} else if ce, ok := err.(*client.ConflictError); !ok || ce.Current != "1" {
		t.Fatalf("bad conflict: %v", err)
	}
	if err := cl.CompareAndSwap("a/b c", "1", "2"); err != nil {
		t.Fatal(err)
	}
	if err := cl.CompareAndSwap("a/b c", "1", "3"); err == nil {
		t.Fatal("stale CAS must fail")
	}
	if err := cl.Delete("a/b c"); err != nil {
		t.Fatal(err)
	}
	if err := cl.Delete("a/b c"); err != client.ErrNotFound {
		t.Fatalf("want ErrNotFound, got %v", err)
	}
}

func TestFollowerRedirectsToLeader(t *testing.T) {
	c := newTestCluster(t, 3, 0)
	lid := c.leaderID()
	var follower string
	for _, id := range c.ids {
		if id != lid {
			follower = c.https[id].Listener.Addr().String()
			break
		}
	}
	cl := client.New(follower) // only knows a follower
	if err := cl.Put("k", "v"); err != nil {
		t.Fatal(err)
	}
	if v, err := cl.Get("k"); err != nil || v != "v" {
		t.Fatalf("got %q, %v", v, err)
	}
}

func TestDataSurvivesLeaderCrash(t *testing.T) {
	c := newTestCluster(t, 3, 0)
	cl := client.New(c.addrs()...)
	for i := 0; i < 20; i++ {
		if err := cl.Put(fmt.Sprintf("k%d", i), fmt.Sprint(i)); err != nil {
			t.Fatal(err)
		}
	}
	old := c.leaderID()
	c.stop(old)
	for i := 0; i < 20; i++ {
		if v, err := cl.Get(fmt.Sprintf("k%d", i)); err != nil || v != fmt.Sprint(i) {
			t.Fatalf("k%d: %q %v", i, v, err)
		}
	}
	c.start(old) // rejoin from durable raft state; state machine rebuilt by replay
	if err := cl.Put("after", "ok"); err != nil {
		t.Fatal(err)
	}
}

// Exactly-once: a retried request (same client ID + seq) must not re-execute.
func TestDuplicateRequestsAppliedOnce(t *testing.T) {
	c := newTestCluster(t, 3, 0)
	lid := c.leaderID()
	c.mu.Lock()
	srv := c.srvs[lid]
	c.mu.Unlock()
	cmd := kv.Command{Op: kv.OpAppend, Key: "k", Value: "x", ClientID: "cli", Seq: 1}
	for i := 0; i < 5; i++ {
		res, err := srv.Do(context.Background(), cmd)
		if err != nil || res.Value != "x" {
			t.Fatalf("retry %d: %+v %v", i, res, err)
		}
	}
	cmd.Seq = 2
	if res, _ := srv.Do(context.Background(), cmd); res.Value != "xx" {
		t.Fatalf("got %q", res.Value)
	}
	if srv.Metrics.Deduped.Load() != 4 {
		t.Fatalf("deduped=%d", srv.Metrics.Deduped.Load())
	}
}

// Concurrent CAS-increments through leader churn: the final counter must equal
// the number of acknowledged increments (no lost or doubled updates).
func TestConcurrentCASCounterWithFailover(t *testing.T) {
	c := newTestCluster(t, 5, 40)
	setup := client.New(c.addrs()...)
	if err := setup.Put("ctr", "0"); err != nil {
		t.Fatal(err)
	}
	var acked atomic.Int64
	var wg sync.WaitGroup
	stop := make(chan struct{})
	for w := 0; w < 4; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			cl := client.New(c.addrs()...)
			for {
				select {
				case <-stop:
					return
				default:
				}
				v, err := cl.Get("ctr")
				if err != nil {
					continue
				}
				var n int
				fmt.Sscan(v, &n)
				switch err := cl.CompareAndSwap("ctr", v, fmt.Sprint(n+1)); err.(type) {
				case nil:
					acked.Add(1)
				}
			}
		}()
	}
	time.Sleep(600 * time.Millisecond)
	c.stop(c.leaderID())
	time.Sleep(900 * time.Millisecond)
	c.stop(c.leaderID()) // second failure: 3 of 5 remain, still a quorum
	time.Sleep(900 * time.Millisecond)
	close(stop)
	wg.Wait()
	v, err := client.New(c.addrs()...).Get("ctr")
	if err != nil {
		t.Fatal(err)
	}
	if v != fmt.Sprint(acked.Load()) || acked.Load() == 0 {
		t.Fatalf("counter=%s but %d increments were acknowledged", v, acked.Load())
	}
	t.Logf("%d acknowledged increments survived two leader crashes", acked.Load())
}

// Linearizability under faults: record a concurrent history on one key while
// the leader is partitioned away and healed, then check it with Wing–Gong.
func TestHistoryIsLinearizableUnderPartition(t *testing.T) {
	c := newTestCluster(t, 5, 0)
	var mu sync.Mutex
	var hist []histOp
	var clock atomic.Int64
	now := func() int64 { return clock.Add(1) }
	record := func(o histOp) { mu.Lock(); hist = append(hist, o); mu.Unlock() }

	var wg sync.WaitGroup
	for w := 0; w < 3; w++ {
		wg.Add(1)
		go func(w int) {
			defer wg.Done()
			cl := client.New(c.addrs()...)
			for i := 0; i < 6; i++ {
				if (i+w)%2 == 0 {
					val := fmt.Sprintf("w%d-%d", w, i)
					call := now()
					if err := cl.Put("reg", val); err != nil {
						t.Errorf("put: %v", err)
						return
					}
					record(histOp{isWrite: true, val: val, found: true, call: call, ret: now()})
				} else {
					call := now()
					v, err := cl.Get("reg")
					if err != nil && err != client.ErrNotFound {
						t.Errorf("get: %v", err)
						return
					}
					record(histOp{val: v, found: err == nil, call: call, ret: now()})
				}
			}
		}(w)
	}
	time.Sleep(100 * time.Millisecond)
	lid := c.leaderID()
	c.net.Isolate(lid, c.ids) // old leader cut off mid-flight
	time.Sleep(1200 * time.Millisecond)
	c.net.Heal()
	wg.Wait()

	if len(hist) == 0 {
		t.Fatal("empty history")
	}
	if !linearizable(hist) {
		t.Fatalf("history of %d ops is NOT linearizable: %+v", len(hist), hist)
	}
	t.Logf("history of %d concurrent ops across a leader partition is linearizable", len(hist))
}

func TestSnapshotsKeepLogBoundedAndRestartRecovers(t *testing.T) {
	c := newTestCluster(t, 3, 20)
	cl := client.New(c.addrs()...)
	for i := 0; i < 120; i++ {
		if err := cl.Put(fmt.Sprintf("k%03d", i), fmt.Sprint(i)); err != nil {
			t.Fatal(err)
		}
	}
	lid := c.leaderID()
	c.mu.Lock()
	logLen := c.nodes[lid].LogLen()
	c.mu.Unlock()
	if logLen > 40 {
		t.Fatalf("log not compacted: %d entries", logLen)
	}
	// Crash and restart a follower: state must be rebuilt from snapshot + log.
	var f string
	for _, id := range c.ids {
		if id != lid {
			f = id
			break
		}
	}
	c.stop(f)
	for i := 120; i < 150; i++ {
		cl.Put(fmt.Sprintf("k%03d", i), fmt.Sprint(i))
	}
	c.start(f)
	for end := time.Now().Add(5 * time.Second); time.Now().Before(end); time.Sleep(20 * time.Millisecond) {
		c.mu.Lock()
		s := c.srvs[f]
		c.mu.Unlock()
		if v, ok := s.StaleGet("k149"); ok && v == "149" {
			if v0, _ := s.StaleGet("k000"); v0 != "0" {
				t.Fatalf("restored replica lost early data: %q", v0)
			}
			return
		}
	}
	t.Fatal("restarted replica never caught up")
}
