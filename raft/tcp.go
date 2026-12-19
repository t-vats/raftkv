package raft

import (
	"context"
	"errors"
	"net"
	"net/rpc"
	"sync"
	"time"
)

// TCPTransport carries Raft RPCs over TCP using net/rpc (gob encoding).
// Connections are dialed lazily, cached, and re-dialed after any error.
type TCPTransport struct {
	addrs map[string]string // node ID -> host:port

	mu      sync.Mutex
	clients map[string]*rpc.Client
}

func NewTCPTransport(addrs map[string]string) *TCPTransport {
	return &TCPTransport{addrs: addrs, clients: map[string]*rpc.Client{}}
}

func (t *TCPTransport) client(to string) (*rpc.Client, error) {
	t.mu.Lock()
	defer t.mu.Unlock()
	if c, ok := t.clients[to]; ok {
		return c, nil
	}
	addr, ok := t.addrs[to]
	if !ok {
		return nil, errors.New("raft: unknown peer " + to)
	}
	conn, err := net.DialTimeout("tcp", addr, 300*time.Millisecond)
	if err != nil {
		return nil, err
	}
	c := rpc.NewClient(conn)
	t.clients[to] = c
	return c, nil
}

func (t *TCPTransport) drop(to string, c *rpc.Client) {
	t.mu.Lock()
	if t.clients[to] == c {
		delete(t.clients, to)
	}
	t.mu.Unlock()
	c.Close()
}

func (t *TCPTransport) call(ctx context.Context, to, method string, args, reply any) error {
	c, err := t.client(to)
	if err != nil {
		return err
	}
	call := c.Go("Raft."+method, args, reply, make(chan *rpc.Call, 1))
	select {
	case <-call.Done:
		if call.Error != nil {
			t.drop(to, c)
		}
		return call.Error
	case <-ctx.Done():
		t.drop(to, c)
		return ctx.Err()
	}
}

func (t *TCPTransport) RequestVote(ctx context.Context, to string, a *RequestVoteArgs) (*RequestVoteReply, error) {
	r := new(RequestVoteReply)
	return r, t.call(ctx, to, "RequestVote", a, r)
}

func (t *TCPTransport) AppendEntries(ctx context.Context, to string, a *AppendEntriesArgs) (*AppendEntriesReply, error) {
	r := new(AppendEntriesReply)
	return r, t.call(ctx, to, "AppendEntries", a, r)
}

func (t *TCPTransport) InstallSnapshot(ctx context.Context, to string, a *InstallSnapshotArgs) (*InstallSnapshotReply, error) {
	r := new(InstallSnapshotReply)
	return r, t.call(ctx, to, "InstallSnapshot", a, r)
}

func (t *TCPTransport) Close() {
	t.mu.Lock()
	defer t.mu.Unlock()
	for id, c := range t.clients {
		c.Close()
		delete(t.clients, id)
	}
}

// rpcService adapts a Handler to net/rpc's method signature requirements.
type rpcService struct{ h Handler }

func (s *rpcService) RequestVote(a *RequestVoteArgs, r *RequestVoteReply) error {
	*r = *s.h.HandleRequestVote(a)
	return nil
}
func (s *rpcService) AppendEntries(a *AppendEntriesArgs, r *AppendEntriesReply) error {
	*r = *s.h.HandleAppendEntries(a)
	return nil
}
func (s *rpcService) InstallSnapshot(a *InstallSnapshotArgs, r *InstallSnapshotReply) error {
	*r = *s.h.HandleInstallSnapshot(a)
	return nil
}

// Serve accepts Raft RPCs for h on l until l is closed.
func Serve(l net.Listener, h Handler) error {
	srv := rpc.NewServer()
	if err := srv.RegisterName("Raft", &rpcService{h}); err != nil {
		return err
	}
	for {
		conn, err := l.Accept()
		if err != nil {
			return err
		}
		go srv.ServeConn(conn)
	}
}
