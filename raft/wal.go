package raft

import (
	"bufio"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"os"
	"path/filepath"
	"sync"
)

// FileStorage is a crash-safe Storage built on a write-ahead log.
//
//	<dir>/wal        append-only records: [len u32][crc32 u32][json]
//	<dir>/snapshot   latest snapshot, replaced atomically (tmp + fsync + rename)
//
// A torn or corrupt tail record (power loss mid-write) is detected by its CRC
// on load and truncated away. Snapshots compact the WAL by rewriting it.
type FileStorage struct {
	mu   sync.Mutex
	dir  string
	f    *os.File
	term uint64
	vote string
	snap Snapshot
	ents []Entry // mirror of on-disk entries, needed to rewrite on compaction
}

type recKind uint8

const (
	recHard recKind = iota + 1
	recAppend
	recTruncate
)

type record struct {
	Kind    recKind
	Term    uint64  `json:",omitempty"`
	Vote    string  `json:",omitempty"`
	Entries []Entry `json:",omitempty"`
	From    uint64  `json:",omitempty"`
}

func OpenFileStorage(dir string) (*FileStorage, error) {
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return nil, err
	}
	s := &FileStorage{dir: dir}
	if err := s.recover(); err != nil {
		return nil, err
	}
	f, err := os.OpenFile(s.walPath(), os.O_WRONLY|os.O_APPEND|os.O_CREATE, 0o644)
	if err != nil {
		return nil, err
	}
	s.f = f
	return s, nil
}

func (s *FileStorage) walPath() string  { return filepath.Join(s.dir, "wal") }
func (s *FileStorage) snapPath() string { return filepath.Join(s.dir, "snapshot") }

func (s *FileStorage) recover() error {
	if b, err := os.ReadFile(s.snapPath()); err == nil {
		if err := json.Unmarshal(b, &s.snap); err != nil {
			return fmt.Errorf("corrupt snapshot: %w", err)
		}
	} else if !errors.Is(err, os.ErrNotExist) {
		return err
	}

	f, err := os.Open(s.walPath())
	if errors.Is(err, os.ErrNotExist) {
		return nil
	} else if err != nil {
		return err
	}
	defer f.Close()

	r := bufio.NewReader(f)
	var good int64
	for {
		var hdr [8]byte
		if _, err := io.ReadFull(r, hdr[:]); err != nil {
			break // EOF or torn header
		}
		n, sum := binary.BigEndian.Uint32(hdr[:4]), binary.BigEndian.Uint32(hdr[4:])
		if n > 1<<30 {
			break
		}
		body := make([]byte, n)
		if _, err := io.ReadFull(r, body); err != nil || crc32.ChecksumIEEE(body) != sum {
			break // torn / corrupt tail
		}
		var rec record
		if err := json.Unmarshal(body, &rec); err != nil {
			break
		}
		s.replay(rec)
		good += int64(8 + n)
	}
	// Drop any garbage tail so later appends start on a record boundary.
	if st, err := f.Stat(); err == nil && st.Size() != good {
		if err := os.Truncate(s.walPath(), good); err != nil {
			return err
		}
	}
	// A crash between writing the snapshot and compacting the WAL leaves
	// entries the snapshot already covers; discard them.
	kept := s.ents[:0]
	for _, e := range s.ents {
		if e.Index > s.snap.Index {
			kept = append(kept, e)
		}
	}
	s.ents = kept
	return nil
}

func (s *FileStorage) replay(r record) {
	switch r.Kind {
	case recHard:
		s.term, s.vote = r.Term, r.Vote
	case recAppend:
		s.ents = append(s.ents, r.Entries...)
	case recTruncate:
		for i, e := range s.ents {
			if e.Index >= r.From {
				s.ents = s.ents[:i]
				break
			}
		}
	}
}

func encode(rec record) ([]byte, error) {
	body, err := json.Marshal(rec)
	if err != nil {
		return nil, err
	}
	buf := make([]byte, 8+len(body))
	binary.BigEndian.PutUint32(buf[:4], uint32(len(body)))
	binary.BigEndian.PutUint32(buf[4:8], crc32.ChecksumIEEE(body))
	copy(buf[8:], body)
	return buf, nil
}

func (s *FileStorage) write(rec record) error {
	buf, err := encode(rec)
	if err != nil {
		return err
	}
	if _, err := s.f.Write(buf); err != nil {
		return err
	}
	return s.f.Sync()
}

func (s *FileStorage) Load() (*Persisted, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return &Persisted{Term: s.term, VotedFor: s.vote, Snapshot: s.snap,
		Entries: append([]Entry(nil), s.ents...)}, nil
}

func (s *FileStorage) SetHardState(term uint64, vote string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := s.write(record{Kind: recHard, Term: term, Vote: vote}); err != nil {
		return err
	}
	s.term, s.vote = term, vote
	return nil
}

func (s *FileStorage) Append(es []Entry) error {
	if len(es) == 0 {
		return nil
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := s.write(record{Kind: recAppend, Entries: es}); err != nil {
		return err
	}
	s.ents = append(s.ents, es...)
	return nil
}

func (s *FileStorage) TruncateFrom(index uint64) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := s.write(record{Kind: recTruncate, From: index}); err != nil {
		return err
	}
	s.replay(record{Kind: recTruncate, From: index})
	return nil
}

func (s *FileStorage) SaveSnapshot(snap Snapshot, remaining []Entry) error {
	s.mu.Lock()
	defer s.mu.Unlock()

	// 1. Snapshot first (atomic replace). If we crash after this, recovery
	//    simply ignores WAL entries the snapshot already covers.
	b, err := json.Marshal(snap)
	if err != nil {
		return err
	}
	if err := atomicWrite(s.snapPath(), b); err != nil {
		return err
	}
	// 2. Compact the WAL: fresh file = hard state + surviving entries.
	tmp := s.walPath() + ".tmp"
	nf, err := os.OpenFile(tmp, os.O_WRONLY|os.O_CREATE|os.O_TRUNC, 0o644)
	if err != nil {
		return err
	}
	for _, rec := range []record{
		{Kind: recHard, Term: s.term, Vote: s.vote},
		{Kind: recAppend, Entries: remaining},
	} {
		if rec.Kind == recAppend && len(remaining) == 0 {
			continue
		}
		buf, err := encode(rec)
		if err != nil {
			nf.Close()
			return err
		}
		if _, err := nf.Write(buf); err != nil {
			nf.Close()
			return err
		}
	}
	if err := nf.Sync(); err != nil {
		nf.Close()
		return err
	}
	if err := os.Rename(tmp, s.walPath()); err != nil {
		nf.Close()
		return err
	}
	syncDir(s.dir)
	s.f.Close()
	s.f = nf // O_WRONLY without O_APPEND, but offset is already at EOF
	s.snap = snap
	s.ents = append([]Entry(nil), remaining...)
	return nil
}

func (s *FileStorage) Close() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.f.Close()
}

func atomicWrite(path string, data []byte) error {
	tmp := path + ".tmp"
	f, err := os.OpenFile(tmp, os.O_WRONLY|os.O_CREATE|os.O_TRUNC, 0o644)
	if err != nil {
		return err
	}
	if _, err := f.Write(data); err != nil {
		f.Close()
		return err
	}
	if err := f.Sync(); err != nil {
		f.Close()
		return err
	}
	if err := f.Close(); err != nil {
		return err
	}
	if err := os.Rename(tmp, path); err != nil {
		return err
	}
	syncDir(filepath.Dir(path))
	return nil
}

func syncDir(dir string) {
	if d, err := os.Open(dir); err == nil {
		d.Sync()
		d.Close()
	}
}
