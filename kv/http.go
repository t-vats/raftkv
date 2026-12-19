package kv

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strconv"
	"time"
)

// Peer describes where a cluster member can be reached.
type Peer struct {
	ID       string
	RaftAddr string
	HTTPAddr string
}

// API is the HTTP front-end of a Server.
//
//	GET    /v1/kv/{key}[?stale=true]       read (linearizable unless stale)
//	PUT    /v1/kv/{key}[?expect=v|?absent=1|?append=1]   write / CAS / append
//	DELETE /v1/kv/{key}
//	GET    /v1/status   GET /healthz   GET /metrics
//
// Writes accept X-Client-ID and X-Seq headers for exactly-once retries.
// Followers answer 307 with the leader's URL, so `curl -L` just works.
type API struct {
	srv   *Server
	peers map[string]Peer
	mux   *http.ServeMux
}

func NewAPI(srv *Server, peers []Peer) *API {
	a := &API{srv: srv, peers: map[string]Peer{}, mux: http.NewServeMux()}
	for _, p := range peers {
		a.peers[p.ID] = p
	}
	a.mux.HandleFunc("GET /v1/kv/{key...}", a.get)
	a.mux.HandleFunc("PUT /v1/kv/{key...}", a.put)
	a.mux.HandleFunc("DELETE /v1/kv/{key...}", a.del)
	a.mux.HandleFunc("GET /v1/status", a.status)
	a.mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) { w.Write([]byte("ok\n")) })
	a.mux.HandleFunc("GET /metrics", a.metrics)
	return a
}

func (a *API) ServeHTTP(w http.ResponseWriter, r *http.Request) { a.mux.ServeHTTP(w, r) }

func (a *API) do(w http.ResponseWriter, r *http.Request, cmd Command) (Result, bool) {
	cmd.ClientID = r.Header.Get("X-Client-ID")
	if s := r.Header.Get("X-Seq"); s != "" {
		cmd.Seq, _ = strconv.ParseUint(s, 10, 64)
	}
	ctx, cancel := context.WithTimeout(r.Context(), 10*time.Second)
	defer cancel()
	res, err := a.srv.Do(ctx, cmd)
	if err == nil {
		return res, true
	}
	switch {
	case errors.Is(err, ErrNotLeader), errors.Is(err, ErrLeaderChanged):
		a.redirect(w, r)
	case errors.Is(err, ErrTimeout), errors.Is(err, context.DeadlineExceeded):
		http.Error(w, err.Error(), http.StatusGatewayTimeout)
	case errors.Is(err, ErrStaleRequest):
		http.Error(w, err.Error(), http.StatusConflict)
	default:
		http.Error(w, err.Error(), http.StatusServiceUnavailable)
	}
	return Result{}, false
}

func (a *API) redirect(w http.ResponseWriter, r *http.Request) {
	a.srv.Metrics.Redirects.Add(1)
	id := a.srv.node.Leader()
	if p, ok := a.peers[id]; ok && id != a.srv.node.Status().ID && p.HTTPAddr != "" {
		w.Header().Set("X-Raft-Leader", id)
		http.Redirect(w, r, "http://"+p.HTTPAddr+r.URL.RequestURI(), http.StatusTemporaryRedirect)
		return
	}
	w.Header().Set("Retry-After", "1")
	http.Error(w, "no leader known, retry", http.StatusServiceUnavailable)
}

func (a *API) get(w http.ResponseWriter, r *http.Request) {
	key := r.PathValue("key")
	if r.URL.Query().Get("stale") == "true" {
		v, ok := a.srv.StaleGet(key)
		writeValue(w, v, ok)
		return
	}
	if res, ok := a.do(w, r, Command{Op: OpGet, Key: key}); ok {
		writeValue(w, res.Value, res.Found)
	}
}

func writeValue(w http.ResponseWriter, v string, found bool) {
	if !found {
		http.Error(w, "key not found", http.StatusNotFound)
		return
	}
	w.Header().Set("Content-Type", "application/octet-stream")
	io.WriteString(w, v)
}

func (a *API) put(w http.ResponseWriter, r *http.Request) {
	body, err := io.ReadAll(io.LimitReader(r.Body, 1<<20))
	if err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	q := r.URL.Query()
	cmd := Command{Op: OpPut, Key: r.PathValue("key"), Value: string(body)}
	switch {
	case q.Has("expect"):
		e := q.Get("expect")
		cmd.Op, cmd.Expect = OpCAS, &e
	case q.Get("absent") == "1":
		cmd.Op = OpCAS
	case q.Get("append") == "1":
		cmd.Op = OpAppend
	}
	res, ok := a.do(w, r, cmd)
	if !ok {
		return
	}
	switch cmd.Op {
	case OpCAS:
		if !res.Found {
			w.WriteHeader(http.StatusConflict)
			io.WriteString(w, res.Value) // current value
			return
		}
	case OpAppend:
		io.WriteString(w, res.Value)
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

func (a *API) del(w http.ResponseWriter, r *http.Request) {
	if res, ok := a.do(w, r, Command{Op: OpDelete, Key: r.PathValue("key")}); ok {
		if !res.Found {
			http.Error(w, "key not found", http.StatusNotFound)
			return
		}
		w.WriteHeader(http.StatusNoContent)
	}
}

func (a *API) status(w http.ResponseWriter, _ *http.Request) {
	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(struct {
		Raft interface{} `json:"raft"`
		Keys int         `json:"keys"`
	}{a.srv.node.Status(), a.srv.Size()})
}

func (a *API) metrics(w http.ResponseWriter, _ *http.Request) {
	m, st := &a.srv.Metrics, a.srv.node.Status()
	isLeader := 0
	if st.Role == "leader" {
		isLeader = 1
	}
	for _, c := range []struct {
		name string
		v    uint64
	}{
		{"raftkv_requests_total", m.Requests.Load()},
		{"raftkv_applied_total", m.Applied.Load()},
		{"raftkv_snapshots_total", m.Snapshots.Load()},
		{"raftkv_redirects_total", m.Redirects.Load()},
		{"raftkv_timeouts_total", m.Timeouts.Load()},
		{"raftkv_deduplicated_total", m.Deduped.Load()},
		{"raftkv_raft_term", st.Term},
		{"raftkv_raft_commit_index", st.CommitIndex},
		{"raftkv_raft_is_leader", uint64(isLeader)},
	} {
		fmt.Fprintf(w, "%s %d\n", c.name, c.v)
	}
}
