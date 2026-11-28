package etcdcompat_test

import (
	"context"
	"fmt"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	clientv3 "go.etcd.io/etcd/client/v3"
)

func TestClientV3DynamicMembership(t *testing.T) {
	cluster := startPelagoCluster(t, 3)
	ctx, cancel := context.WithTimeout(context.Background(), 45*time.Second)
	defer cancel()

	cli := newClient(t, cluster.endpoint(0))
	if _, err := cli.Put(ctx, "/compat/dyn/before", "v1"); err != nil {
		t.Fatalf("Put before MemberAdd failed: %v", err)
	}

	ml0, err := cli.MemberList(ctx)
	if err != nil || len(ml0.Members) != 3 {
		t.Fatalf("expected 3 initial members, got %+v err=%v", ml0, err)
	}

	// Start joining node 3 with --initial-members 0,1,2.
	node3ClientAddr := freeAddr(t)
	node3PeerAddr := freeAddr(t)
	node3DataDir := filepath.Join(t.TempDir(), "node-3")
	joinPeers := cluster.peersArg + fmt.Sprintf(",3=%s", node3PeerAddr)
	joinClientURLs := cluster.clientURLsArg + fmt.Sprintf(",3=http://%s", node3ClientAddr)

	cmd3 := exec.Command(
		cluster.bin,
		"--id", "3",
		"--cluster", cluster.clusterName,
		"--listen-client", node3ClientAddr,
		"--listen-peer", node3PeerAddr,
		"--peers", joinPeers,
		"--client-urls", joinClientURLs,
		"--initial-members", "0,1,2",
		"--data-dir", node3DataDir,
		"--snapshot-every", "200",
		"--progress-notify-secs", "1",
	)
	if err := cmd3.Start(); err != nil {
		t.Fatalf("start joining pelagod node 3: %v", err)
	}
	t.Cleanup(func() {
		if cmd3.Process != nil {
			_ = cmd3.Process.Kill()
			_ = cmd3.Wait()
		}
	})

	// Wait until node 3 responds to Status before MemberAdd.
	node3EP := "http://" + node3ClientAddr
	waitEndpointReady(t, node3EP, time.Now().Add(15*time.Second))

	// MemberAdd node 3 using unmodified etcd clientv3.
	addResp, err := cli.MemberAdd(ctx, []string{"http://" + node3PeerAddr})
	if err != nil {
		t.Fatalf("MemberAdd failed: %v", err)
	}
	if addResp.Member == nil || addResp.Member.ID != 4 {
		t.Fatalf("expected added member ID 4 (wire_member_id(3)), got %+v", addResp.Member)
	}
	if len(addResp.Members) != 4 {
		t.Fatalf("expected 4 members after MemberAdd, got %d", len(addResp.Members))
	}

	// Write via node 0, then read both keys from joining node 3.
	if _, err := cli.Put(ctx, "/compat/dyn/after", "v2"); err != nil {
		t.Fatalf("Put after MemberAdd failed: %v", err)
	}
	cli3 := newClient(t, node3EP)
	for _, tc := range []struct {
		key  string
		want string
	}{
		{"/compat/dyn/before", "v1"},
		{"/compat/dyn/after", "v2"},
	} {
		gr, err := cli3.Get(ctx, tc.key)
		if err != nil || len(gr.Kvs) != 1 || string(gr.Kvs[0].Value) != tc.want {
			t.Fatalf("node 3 Get(%q) = %+v, err=%v (want %q)", tc.key, gr, err, tc.want)
		}
	}

	// MemberUpdate node 3's peer URLs.
	updatedPeers := []string{"http://" + node3PeerAddr, "https://" + node3PeerAddr}
	updResp, err := cli.MemberUpdate(ctx, addResp.Member.ID, updatedPeers)
	if err != nil {
		t.Fatalf("MemberUpdate failed: %v", err)
	}
	var foundUpdated bool
	for _, m := range updResp.Members {
		if m.ID == addResp.Member.ID &&
			len(m.PeerURLs) == 2 &&
			m.PeerURLs[0] == updatedPeers[0] &&
			m.PeerURLs[1] == updatedPeers[1] {
			foundUpdated = true
		}
	}
	if !foundUpdated {
		t.Fatalf("MemberUpdate did not persist %v in %+v", updatedPeers, updResp.Members)
	}

	// MemberRemove node 2 (wire ID 3), kill node 2, and verify new quorum {0, 1, 3} commits.
	remResp, err := cli.MemberRemove(ctx, 3)
	if err != nil {
		t.Fatalf("MemberRemove failed: %v", err)
	}
	if len(remResp.Members) != 3 {
		t.Fatalf("expected 3 members after MemberRemove, got %d", len(remResp.Members))
	}
	for _, m := range remResp.Members {
		if m.ID == 3 {
			t.Fatalf("removed member ID 3 still present in %+v", remResp.Members)
		}
	}

	cluster.killNode(2)

	if _, err := cli3.Put(ctx, "/compat/dyn/post-remove", "v3"); err != nil {
		t.Fatalf("Put on new quorum {0,1,3} failed: %v", err)
	}
	cli1 := newClient(t, cluster.endpoint(1))
	gr, err := cli1.Get(ctx, "/compat/dyn/post-remove")
	if err != nil || len(gr.Kvs) != 1 || string(gr.Kvs[0].Value) != "v3" {
		t.Fatalf("node 1 Get after MemberRemove = %+v, err=%v", gr, err)
	}

	// Also verify MemberList on node 3 matches 3 members.
	ml3, err := cli3.MemberList(ctx)
	if err != nil || len(ml3.Members) != 3 {
		t.Fatalf("node 3 MemberList failed: %+v err=%v", ml3, err)
	}
	_ = strings.TrimSpace("")
}

func waitEndpointReady(t *testing.T, ep string, deadline time.Time) {
	t.Helper()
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
	t.Fatalf("endpoint %s did not become ready before deadline", ep)
}
