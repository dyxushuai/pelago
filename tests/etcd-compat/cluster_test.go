package etcdcompat_test

import (
	"context"
	"fmt"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	clientv3 "go.etcd.io/etcd/client/v3"
)

type pelagoNode struct {
	id         int
	clientAddr string
	peerAddr   string
	dataDir    string
	cmd        *exec.Cmd
}

type pelagoCluster struct {
	t             *testing.T
	bin           string
	clusterName   string
	peersArg      string
	clientURLsArg string
	nodes         []*pelagoNode
}

func resolvePelagodBin(t *testing.T) string {
	t.Helper()
	if env := os.Getenv("PELAGOD_BIN"); env != "" {
		if _, err := os.Stat(env); err == nil {
			return env
		}
		t.Fatalf("PELAGOD_BIN=%q does not exist", env)
	}
	candidates := []string{
		filepath.Join("..", "..", "target", "debug", "pelagod"),
		filepath.Join("..", "..", "target", "release", "pelagod"),
	}
	for _, c := range candidates {
		abs, err := filepath.Abs(c)
		if err == nil {
			if _, statErr := os.Stat(abs); statErr == nil {
				return abs
			}
		}
	}
	t.Fatalf("pelagod binary not found; run `cargo build --bin pelagod` or set PELAGOD_BIN")
	return ""
}

func freeAddr(t *testing.T) string {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("allocate ephemeral port: %v", err)
	}
	addr := ln.Addr().String()
	_ = ln.Close()
	return addr
}

func startPelagoCluster(t *testing.T, size int) *pelagoCluster {
	t.Helper()
	bin := resolvePelagodBin(t)
	rootDir := t.TempDir()

	nodes := make([]*pelagoNode, size)
	peersParts := make([]string, size)
	clientParts := make([]string, size)
	for i := 0; i < size; i++ {
		cAddr := freeAddr(t)
		pAddr := freeAddr(t)
		nodes[i] = &pelagoNode{
			id:         i,
			clientAddr: cAddr,
			peerAddr:   pAddr,
			dataDir:    filepath.Join(rootDir, fmt.Sprintf("node-%d", i)),
		}
		peersParts[i] = fmt.Sprintf("%d=%s", i, pAddr)
		clientParts[i] = fmt.Sprintf("%d=http://%s", i, cAddr)
	}

	c := &pelagoCluster{
		t:             t,
		bin:           bin,
		clusterName:   fmt.Sprintf("pelago-compat-%d", time.Now().UnixNano()),
		peersArg:      strings.Join(peersParts, ","),
		clientURLsArg: strings.Join(clientParts, ","),
		nodes:         nodes,
	}

	for i := 0; i < size; i++ {
		c.startNode(i)
	}

	t.Cleanup(func() {
		c.stopAll()
	})

	// Wait until every node answers Maintenance.Status and a quorum write succeeds.
	deadline := time.Now().Add(15 * time.Second)
	for i := 0; i < size; i++ {
		c.waitReady(i, deadline)
	}
	return c
}

func (c *pelagoCluster) startNode(id int) {
	c.t.Helper()
	n := c.nodes[id]
	if n.cmd != nil {
		c.t.Fatalf("node %d already running", id)
	}
	cmd := exec.Command(
		c.bin,
		"--id", fmt.Sprintf("%d", n.id),
		"--cluster", c.clusterName,
		"--listen-client", n.clientAddr,
		"--listen-peer", n.peerAddr,
		"--peers", c.peersArg,
		"--client-urls", c.clientURLsArg,
		"--data-dir", n.dataDir,
		"--snapshot-every", "200",
		"--progress-notify-secs", "1",
	)
	if err := cmd.Start(); err != nil {
		c.t.Fatalf("start pelagod node %d: %v", id, err)
	}
	n.cmd = cmd
}

func (c *pelagoCluster) killNode(id int) {
	c.t.Helper()
	n := c.nodes[id]
	if n.cmd == nil {
		return
	}
	_ = n.cmd.Process.Kill()
	_ = n.cmd.Wait()
	n.cmd = nil
}

func (c *pelagoCluster) stopAll() {
	for _, n := range c.nodes {
		if n.cmd != nil {
			_ = n.cmd.Process.Kill()
			_ = n.cmd.Wait()
			n.cmd = nil
		}
	}
}

func (c *pelagoCluster) endpoints() []string {
	eps := make([]string, len(c.nodes))
	for i, n := range c.nodes {
		eps[i] = "http://" + n.clientAddr
	}
	return eps
}

func (c *pelagoCluster) endpoint(id int) string {
	return "http://" + c.nodes[id].clientAddr
}

func (c *pelagoCluster) waitReady(id int, deadline time.Time) {
	c.t.Helper()
	ep := c.endpoint(id)
	for time.Now().Before(deadline) {
		cli, err := clientv3.New(clientv3.Config{
			Endpoints:   []string{ep},
			DialTimeout: 500 * time.Millisecond,
		})
		if err == nil {
			ctx, cancel := context.WithTimeout(context.Background(), 500*time.Millisecond)
			st, stErr := cli.Status(ctx, ep)
			cancel()
			_ = cli.Close()
			if stErr == nil && st.Leader != 0 {
				return
			}
		}
		time.Sleep(50 * time.Millisecond)
	}
	c.t.Fatalf("pelagod node %d (%s) did not become ready before deadline", id, ep)
}

func newClient(t *testing.T, endpoints ...string) *clientv3.Client {
	t.Helper()
	cli, err := clientv3.New(clientv3.Config{
		Endpoints:   endpoints,
		DialTimeout: 3 * time.Second,
	})
	if err != nil {
		t.Fatalf("clientv3.New(%v): %v", endpoints, err)
	}
	t.Cleanup(func() {
		_ = cli.Close()
	})
	return cli
}
