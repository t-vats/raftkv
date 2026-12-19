package raft

import (
	"fmt"
	"os"
	"path/filepath"
	"testing"
	"time"
)

func TestInitialElection(t *testing.T) {
	c := newCluster(t, 3, 0)
	l := c.leader()
	term := l.Status().Term
	time.Sleep(500 * time.Millisecond)
	if got := c.leader().Status().Term; got != term {
		t.Fatalf("term changed without failures: %d -> %d", term, got)
	}
}

func TestSingleNodeCluster(t *testing.T) {
	c := newCluster(t, 1, 0)
	c.leader()
	c.submit("solo", 1)
}

func TestReplicationAndAgreement(t *testing.T) {
	c := newCluster(t, 5, 0)
	c.leader()
	for i := 0; i < 20; i++ {
		c.submit(fmt.Sprintf("cmd-%d", i), 5)
	}
}

func TestLeaderFailureReelection(t *testing.T) {
	c := newCluster(t, 3, 0)
	l := c.leader()
	c.submit("before", 3)
	old := l.cfg.ID
	c.crash(old)
	nl := c.leader()
	if nl.cfg.ID == old {
		t.Fatal("old leader still leading")
	}
	c.submit("after", 2)
	c.restart(old)
	idx := c.submit("after-rejoin", 3)
	c.waitApplied(old, idx, "after-rejoin")
}

func TestNoQuorumNoCommit(t *testing.T) {
	c := newCluster(t, 5, 0)
	l := c.leader()
	lid := l.cfg.ID
	// Leave the leader with one follower only (minority of 2/5).
	var keep string
	for _, id := range c.ids {
		if id != lid {
			keep = id
			break
		}
	}
	var others []string
	for _, id := range c.ids {
		if id != lid && id != keep {
			others = append(others, id)
		}
	}
	c.net.Partition([]string{lid, keep}, others)
	idx, _, ok := l.Propose([]byte("minority"))
	if !ok {
		t.Fatal("leader refused proposal")
	}
	time.Sleep(600 * time.Millisecond)
	if n := c.countApplied(idx, "minority"); n != 0 {
		t.Fatalf("committed without a quorum on %d nodes", n)
	}
}

// The classic Raft figure-8-ish scenario: a deposed leader holds uncommitted
// entries that must be overwritten once it rejoins.
func TestPartitionedLeaderLogIsRepaired(t *testing.T) {
	c := newCluster(t, 5, 0)
	l := c.leader()
	c.submit("committed-1", 5)

	lid := l.cfg.ID
	var minority, majority []string
	minority = append(minority, lid)
	for _, id := range c.ids {
		if id == lid {
			continue
		}
		if len(minority) < 2 {
			minority = append(minority, id)
		} else {
			majority = append(majority, id)
		}
	}
	c.net.Partition(minority, majority)
	for i := 0; i < 3; i++ { // doomed entries on the stale leader
		l.Propose([]byte(fmt.Sprintf("doomed-%d", i)))
	}
	nl := c.leader(majority...)
	for i := 0; i < 5; i++ {
		c.submit(fmt.Sprintf("majority-%d", i), 3)
	}
	_ = nl
	c.net.Heal()
	idx := c.submit("post-heal", 5) // all five must converge
	for _, id := range c.ids {
		c.waitApplied(id, idx, "post-heal")
	}
	// Doomed entries must never have been applied anywhere.
	c.mu.Lock()
	defer c.mu.Unlock()
	for id, log := range c.applied {
		for i, v := range log {
			if len(v) >= 6 && v[:6] == "doomed" {
				t.Fatalf("%s applied uncommitted %q at %d", id, v, i)
			}
		}
	}
}

func TestPersistenceAcrossFullClusterRestart(t *testing.T) {
	c := newCluster(t, 3, 0)
	c.leader()
	var idxs []uint64
	for i := 0; i < 10; i++ {
		idxs = append(idxs, c.submit(fmt.Sprintf("durable-%d", i), 3))
	}
	for _, id := range c.ids {
		c.crash(id)
	}
	for _, id := range c.ids {
		c.restart(id)
	}
	c.leader()
	c.submit("fresh", 3) // forces re-commit of old-term entries via the no-op
	for _, id := range c.ids {
		for i, ix := range idxs {
			c.waitApplied(id, ix, fmt.Sprintf("durable-%d", i))
		}
	}
}

func TestSnapshotCompactionAndInstallOnLaggingFollower(t *testing.T) {
	c := newCluster(t, 3, 10)
	l := c.leader()
	var lag string
	for _, id := range c.ids {
		if id != l.cfg.ID {
			lag = id
			break
		}
	}
	c.crash(lag)
	var last uint64
	for i := 0; i < 60; i++ {
		last = c.submit(fmt.Sprintf("s-%d", i), 2)
	}
	if got := c.leader().LogLen(); got >= 60 {
		t.Fatalf("log was not compacted: %d entries retained", got)
	}
	c.restart(lag) // its log ends far before the leader's snapshot base
	c.waitApplied(lag, last, "s-59")
	if c.snapAt[lag] == 0 {
		t.Fatal("lagging follower caught up without InstallSnapshot")
	}
	c.submit("tail", 3)
}

func TestPreVoteStopsDisruptiveRejoin(t *testing.T) {
	c := newCluster(t, 3, 0)
	l := c.leader()
	term := l.Status().Term
	var iso string
	for _, id := range c.ids {
		if id != l.cfg.ID {
			iso = id
			break
		}
	}
	c.net.Isolate(iso, c.ids)
	time.Sleep(1500 * time.Millisecond) // many election timeouts elapse
	c.net.Heal()
	time.Sleep(800 * time.Millisecond)
	if got := c.leader().Status().Term; got != term {
		t.Fatalf("isolated node's rejoin disrupted the cluster: term %d -> %d", term, got)
	}
	c.submit("still-works", 3)
}

func TestUnreliableNetworkConcurrentClients(t *testing.T) {
	c := newCluster(t, 5, 25)
	c.leader()
	c.net.SetUnreliable(0.1, 20*time.Millisecond)
	done := make(chan struct{})
	for w := 0; w < 4; w++ {
		go func(w int) {
			defer func() { done <- struct{}{} }()
			for i := 0; i < 15; i++ {
				c.submit(fmt.Sprintf("w%d-%d", w, i), 3)
			}
		}(w)
	}
	// Churn: crash/restart a node mid-flight.
	go func() {
		time.Sleep(300 * time.Millisecond)
		c.crash("n4")
		time.Sleep(400 * time.Millisecond)
		c.restart("n4")
	}()
	for w := 0; w < 4; w++ {
		<-done
	}
	c.net.SetUnreliable(0, 0)
	c.submit("final", 5)
}

// ---- WAL ----

func TestFileStorageRoundTripTruncateAndSnapshot(t *testing.T) {
	dir := t.TempDir()
	s, err := OpenFileStorage(dir)
	if err != nil {
		t.Fatal(err)
	}
	s.SetHardState(3, "n1")
	s.Append([]Entry{{Index: 1, Term: 1, Data: []byte("a")}, {Index: 2, Term: 1, Data: []byte("b")}, {Index: 3, Term: 2, Data: []byte("c")}})
	s.TruncateFrom(3)
	s.Append([]Entry{{Index: 3, Term: 3, Data: []byte("c2")}})
	s.Close()

	s, _ = OpenFileStorage(dir)
	p, _ := s.Load()
	if p.Term != 3 || p.VotedFor != "n1" || len(p.Entries) != 3 || string(p.Entries[2].Data) != "c2" {
		t.Fatalf("bad recovery: %+v", p)
	}
	if err := s.SaveSnapshot(Snapshot{Index: 2, Term: 1, Data: []byte("state")}, p.Entries[2:]); err != nil {
		t.Fatal(err)
	}
	s.Append([]Entry{{Index: 4, Term: 3, Data: []byte("d")}})
	s.Close()

	s, _ = OpenFileStorage(dir)
	defer s.Close()
	p, _ = s.Load()
	if p.Snapshot.Index != 2 || string(p.Snapshot.Data) != "state" || p.Term != 3 ||
		len(p.Entries) != 2 || p.Entries[0].Index != 3 || p.Entries[1].Index != 4 {
		t.Fatalf("bad recovery after compaction: %+v", p)
	}
}

func TestFileStorageDiscardsTornTail(t *testing.T) {
	dir := t.TempDir()
	s, _ := OpenFileStorage(dir)
	s.Append([]Entry{{Index: 1, Term: 1, Data: []byte("ok")}})
	s.Append([]Entry{{Index: 2, Term: 1, Data: []byte("will-be-torn")}})
	s.Close()
	// Simulate power loss mid-write: chop the last few bytes.
	wal := filepath.Join(dir, "wal")
	st, _ := os.Stat(wal)
	if err := os.Truncate(wal, st.Size()-5); err != nil {
		t.Fatal(err)
	}
	s, err := OpenFileStorage(dir)
	if err != nil {
		t.Fatal(err)
	}
	p, _ := s.Load()
	if len(p.Entries) != 1 || string(p.Entries[0].Data) != "ok" {
		t.Fatalf("torn record not discarded: %+v", p.Entries)
	}
	// The log must remain appendable and consistent afterwards.
	s.Append([]Entry{{Index: 2, Term: 2, Data: []byte("new")}})
	s.Close()
	s, _ = OpenFileStorage(dir)
	defer s.Close()
	p, _ = s.Load()
	if len(p.Entries) != 2 || string(p.Entries[1].Data) != "new" {
		t.Fatalf("append after recovery broken: %+v", p.Entries)
	}
}
