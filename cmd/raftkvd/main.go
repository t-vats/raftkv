// Command raftkvd runs one replica of the raftkv cluster.
//
//	raftkvd -id n1 -data ./data/n1 -http :8001 \
//	  -cluster 'n1=127.0.0.1:7001@127.0.0.1:8001,n2=127.0.0.1:7002@127.0.0.1:8002,n3=127.0.0.1:7003@127.0.0.1:8003'
//
// -cluster lists every member as id=raftAddr@httpAddr (including this one).
package main

import (
	"context"
	"flag"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"os"
	"os/signal"
	"path/filepath"
	"strings"
	"syscall"
	"time"

	"github.com/YOUR_GITHUB_USERNAME/raftkv/kv"
	"github.com/YOUR_GITHUB_USERNAME/raftkv/raft"
)

func main() {
	var (
		id       = flag.String("id", "", "this node's ID (must appear in -cluster)")
		dataDir  = flag.String("data", "./data", "directory for the WAL and snapshots")
		cluster  = flag.String("cluster", "", "members: id=raftAddr@httpAddr,...")
		snapAt   = flag.Int("snapshot-threshold", 1000, "compact the log after this many entries (0=off)")
		logLevel = flag.String("log-level", "info", "debug|info|warn|error")
	)
	flag.Parse()

	var lvl slog.Level
	if err := lvl.UnmarshalText([]byte(*logLevel)); err != nil {
		fatal(err)
	}
	logger := slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: lvl}))

	peers, err := parseCluster(*cluster)
	if err != nil || *id == "" {
		fmt.Fprintln(os.Stderr, "usage: raftkvd -id ID -cluster id=raftAddr@httpAddr,... [-data DIR]")
		if err != nil {
			fmt.Fprintln(os.Stderr, "error:", err)
		}
		os.Exit(2)
	}
	var self kv.Peer
	raftAddrs := map[string]string{}
	var others []string
	for _, p := range peers {
		raftAddrs[p.ID] = p.RaftAddr
		if p.ID == *id {
			self = p
		} else {
			others = append(others, p.ID)
		}
	}
	if self.ID == "" {
		fatal(fmt.Errorf("-id %q not in -cluster", *id))
	}

	store, err := raft.OpenFileStorage(filepath.Join(*dataDir, *id))
	if err != nil {
		fatal(err)
	}
	tr := raft.NewTCPTransport(raftAddrs)
	node, applyCh, err := raft.NewNode(raft.Config{ID: *id, Peers: others, Logger: logger}, tr, store)
	if err != nil {
		fatal(err)
	}
	srv := kv.NewServer(node, applyCh, kv.Options{SnapshotThreshold: *snapAt})

	rl, err := net.Listen("tcp", self.RaftAddr)
	if err != nil {
		fatal(err)
	}
	go raft.Serve(rl, node)
	node.Start()

	hs := &http.Server{Addr: self.HTTPAddr, Handler: kv.NewAPI(srv, peers), ReadHeaderTimeout: 5 * time.Second}
	go func() {
		logger.Info("serving", "id", *id, "raft", self.RaftAddr, "http", self.HTTPAddr)
		if err := hs.ListenAndServe(); err != http.ErrServerClosed {
			fatal(err)
		}
	}()

	sig := make(chan os.Signal, 1)
	signal.Notify(sig, syscall.SIGINT, syscall.SIGTERM)
	<-sig
	logger.Info("shutting down")
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	hs.Shutdown(ctx)
	rl.Close()
	node.Stop()
	tr.Close()
	store.Close()
}

func parseCluster(s string) ([]kv.Peer, error) {
	var out []kv.Peer
	for _, part := range strings.Split(s, ",") {
		part = strings.TrimSpace(part)
		if part == "" {
			continue
		}
		id, rest, ok := strings.Cut(part, "=")
		raftAddr, httpAddr, ok2 := strings.Cut(rest, "@")
		if !ok || !ok2 || id == "" || raftAddr == "" || httpAddr == "" {
			return nil, fmt.Errorf("bad member %q (want id=raftAddr@httpAddr)", part)
		}
		out = append(out, kv.Peer{ID: id, RaftAddr: raftAddr, HTTPAddr: httpAddr})
	}
	if len(out) == 0 {
		return nil, fmt.Errorf("-cluster is required")
	}
	return out, nil
}

func fatal(err error) {
	fmt.Fprintln(os.Stderr, "fatal:", err)
	os.Exit(1)
}
