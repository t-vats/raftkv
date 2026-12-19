package raft

import "sync"

// Snapshot is a point-in-time image of the replicated state machine.
type Snapshot struct {
	Index uint64
	Term  uint64
	Data  []byte
}

// Persisted is everything recovered from stable storage at startup.
type Persisted struct {
	Term     uint64
	VotedFor string
	Snapshot Snapshot
	// Entries follow the snapshot contiguously (Entries[0].Index == Snapshot.Index+1).
	Entries []Entry
}

// Storage is Raft's stable storage. Every method must be durable (fsynced)
// before it returns: Raft replies to RPCs only after the write succeeds.
type Storage interface {
	Load() (*Persisted, error)
	SetHardState(term uint64, votedFor string) error
	Append(entries []Entry) error
	// TruncateFrom removes all entries with Index >= index.
	TruncateFrom(index uint64) error
	// SaveSnapshot durably stores snap and discards every log entry up to
	// snap.Index. remaining are the entries that follow the snapshot.
	SaveSnapshot(snap Snapshot, remaining []Entry) error
	Close() error
}

// MemStorage is an in-memory Storage. It survives Node restarts within one
// process, which is how the test-suite simulates crash/recovery.
type MemStorage struct {
	mu sync.Mutex
	p  Persisted
}

func NewMemStorage() *MemStorage { return &MemStorage{} }

func (m *MemStorage) Load() (*Persisted, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	cp := m.p
	cp.Entries = append([]Entry(nil), m.p.Entries...)
	return &cp, nil
}

func (m *MemStorage) SetHardState(term uint64, votedFor string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.p.Term, m.p.VotedFor = term, votedFor
	return nil
}

func (m *MemStorage) Append(es []Entry) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.p.Entries = append(m.p.Entries, es...)
	return nil
}

func (m *MemStorage) TruncateFrom(index uint64) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	for i, e := range m.p.Entries {
		if e.Index >= index {
			m.p.Entries = m.p.Entries[:i]
			break
		}
	}
	return nil
}

func (m *MemStorage) SaveSnapshot(s Snapshot, remaining []Entry) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.p.Snapshot = s
	m.p.Entries = append([]Entry(nil), remaining...)
	return nil
}

func (m *MemStorage) Close() error { return nil }
