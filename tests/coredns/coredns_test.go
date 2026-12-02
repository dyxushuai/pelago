package coredns_test

import (
	"context"
	"fmt"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	clientv3 "go.etcd.io/etcd/client/v3"
)

const corednsImage = "coredns/coredns:1.12.0"

func freeTCPPort(t *testing.T) int {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("bind ephemeral port: %v", err)
	}
	port := ln.Addr().(*net.TCPAddr).Port
	_ = ln.Close()
	return port
}

func resolvePelagodBin(t *testing.T) string {
	t.Helper()
	if env := os.Getenv("PELAGOD_BIN"); env != "" {
		return env
	}
	for _, rel := range []string{"../../target/debug/pelagod", "../../target/release/pelagod"} {
		if abs, err := filepath.Abs(rel); err == nil {
			if _, err := os.Stat(abs); err == nil {
				return abs
			}
		}
	}
	t.Fatalf("pelagod binary not found; build with `cargo build --bin pelagod`")
	return ""
}

func startCoreDNS(t *testing.T, tmpDir, corefilePath string) func() string {
	t.Helper()
	if bin := os.Getenv("PELAGO_COREDNS_BIN"); bin != "" {
		logPath := filepath.Join(tmpDir, "coredns.log")
		logFile, err := os.Create(logPath)
		if err != nil {
			t.Fatalf("create coredns log: %v", err)
		}
		cmd := exec.Command(bin, "-conf", corefilePath)
		cmd.Stdout = logFile
		cmd.Stderr = logFile
		if err := cmd.Start(); err != nil {
			_ = logFile.Close()
			t.Fatalf("start coredns binary: %v", err)
		}
		t.Cleanup(func() {
			if cmd.Process != nil {
				_ = cmd.Process.Kill()
				_, _ = cmd.Process.Wait()
			}
			_ = logFile.Close()
		})
		return func() string {
			b, _ := os.ReadFile(logPath)
			return string(b)
		}
	}

	containerName := fmt.Sprintf("plg-coredns-e2e-%d", os.Getpid())
	_ = exec.Command("docker", "rm", "-f", containerName).Run()
	t.Cleanup(func() {
		_ = exec.Command("docker", "rm", "-f", containerName).Run()
	})

	startCoredns := exec.Command(
		"docker", "run", "-d", "--rm",
		"--name", containerName,
		"--network", "host",
		"-v", corefilePath+":/etc/coredns/Corefile:ro",
		corednsImage,
		"-conf", "/etc/coredns/Corefile",
	)
	if out, err := startCoredns.CombinedOutput(); err != nil {
		t.Fatalf("start coredns container: %v\n%s", err, out)
	}
	return func() string {
		logs, _ := exec.Command("docker", "logs", containerName).CombinedOutput()
		return string(logs)
	}
}

func TestRealCoreDNSEtcdPluginAgainstThreeNodePelago(t *testing.T) {
	if os.Getenv("PELAGO_RUN_COREDNS") != "1" {
		t.Skip("set PELAGO_RUN_COREDNS=1 (or run ./scripts/check-coredns.sh) to run Docker CoreDNS integration test")
	}

	bin := resolvePelagodBin(t)
	tmpDir := t.TempDir()
	_ = os.Chmod(tmpDir, 0o755)

	clientPorts := make([]int, 3)
	peerPorts := make([]int, 3)
	peerSpecs := make([]string, 3)
	endpoints := make([]string, 3)
	for i := 0; i < 3; i++ {
		clientPorts[i] = freeTCPPort(t)
		peerPorts[i] = freeTCPPort(t)
		peerSpecs[i] = fmt.Sprintf("%d=127.0.0.1:%d", i, peerPorts[i])
		endpoints[i] = fmt.Sprintf("http://127.0.0.1:%d", clientPorts[i])
	}
	peersArg := strings.Join(peerSpecs, ",")

	procs := make([]*exec.Cmd, 3)
	t.Cleanup(func() {
		for _, p := range procs {
			if p != nil && p.Process != nil {
				_ = p.Process.Kill()
				_, _ = p.Process.Wait()
			}
		}
	})
	for i := 0; i < 3; i++ {
		dataDir := filepath.Join(tmpDir, fmt.Sprintf("node-%d", i))
		_ = os.MkdirAll(dataDir, 0o755)
		cmd := exec.Command(
			bin,
			"--id", fmt.Sprintf("%d", i),
			"--cluster", "pelago-coredns-e2e",
			"--listen-client", fmt.Sprintf("127.0.0.1:%d", clientPorts[i]),
			"--listen-peer", fmt.Sprintf("127.0.0.1:%d", peerPorts[i]),
			"--peers", peersArg,
			"--data-dir", dataDir,
		)
		logFile, err := os.Create(filepath.Join(tmpDir, fmt.Sprintf("node-%d.log", i)))
		if err != nil {
			t.Fatalf("create node log: %v", err)
		}
		cmd.Stdout = logFile
		cmd.Stderr = logFile
		if err := cmd.Start(); err != nil {
			t.Fatalf("start pelagod %d: %v", i, err)
		}
		procs[i] = cmd
	}

	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()

	cli, err := clientv3.New(clientv3.Config{
		Endpoints:   endpoints,
		DialTimeout: 3 * time.Second,
	})
	if err != nil {
		t.Fatalf("connect etcd clientv3: %v", err)
	}
	defer func() { _ = cli.Close() }()

	// Seed SkyDNS records for domain pelago.local.
	if _, err := cli.Put(ctx, "/skydns/local/pelago/svc/api/ep1",
		`{"host":"10.42.0.10","port":8443,"priority":10,"weight":100,"text":"pelago-dns-v1","ttl":30}`); err != nil {
		t.Fatalf("put ep1: %v", err)
	}
	if _, err := cli.Put(ctx, "/skydns/local/pelago/svc/api/ep2",
		`{"host":"10.42.0.11","port":8443,"priority":10,"weight":100,"ttl":30}`); err != nil {
		t.Fatalf("put ep2: %v", err)
	}

	if _, err := cli.Put(ctx, "/skydns/local/pelago/txt/note",
		`{"text":"pelago-dns-v1","ttl":30}`); err != nil {
		t.Fatalf("put txt note: %v", err)
	}

	dnsPort := freeTCPPort(t)
	corefilePath := filepath.Join(tmpDir, "Corefile")
	corefile := fmt.Sprintf(`pelago.local:%d {
    bind 127.0.0.1
    log
    etcd {
        path /skydns
        endpoint %s
    }
    errors
}
`, dnsPort, strings.Join(endpoints, " "))
	if err := os.WriteFile(corefilePath, []byte(corefile), 0o644); err != nil {
		t.Fatalf("write Corefile: %v", err)
	}

	readLogs := startCoreDNS(t, tmpDir, corefilePath)

	dnsAddr := fmt.Sprintf("127.0.0.1:%d", dnsPort)
	resolver := &net.Resolver{
		PreferGo: true,
		Dial: func(ctx context.Context, network, _ string) (net.Conn, error) {
			var d net.Dialer
			return d.DialContext(ctx, "udp", dnsAddr)
		},
	}

	var addrs []string
	deadline := time.Now().Add(15 * time.Second)
	for time.Now().Before(deadline) {
		addrs, err = resolver.LookupHost(ctx, "api.svc.pelago.local")
		if err == nil && len(addrs) == 2 {
			break
		}
		time.Sleep(150 * time.Millisecond)
	}
	if err != nil {
		t.Fatalf("CoreDNS LookupHost failed: %v\ncoredns logs:\n%s", err, readLogs())
	}
	slices.Sort(addrs)
	if !slices.Equal(addrs, []string{"10.42.0.10", "10.42.0.11"}) {
		t.Fatalf("unexpected A records from CoreDNS: %v", addrs)
	}

	_, srvs, err := resolver.LookupSRV(ctx, "", "", "api.svc.pelago.local")
	if err != nil || len(srvs) != 2 {
		t.Fatalf("CoreDNS LookupSRV failed: err=%v srvs=%v", err, srvs)
	}
	txts, err := resolver.LookupTXT(ctx, "note.txt.pelago.local")
	if err != nil || !slices.Contains(txts, "pelago-dns-v1") {
		t.Fatalf("CoreDNS LookupTXT failed: err=%v txts=%v\ncoredns logs:\n%s", err, txts, readLogs())
	}

	// Dynamic update + deletion reflected through CoreDNS.
	if _, err := cli.Delete(ctx, "/skydns/local/pelago/svc/api/ep2"); err != nil {
		t.Fatalf("delete ep2: %v", err)
	}
	addrsAfter, err := resolver.LookupHost(ctx, "api.svc.pelago.local")
	if err != nil || !slices.Equal(addrsAfter, []string{"10.42.0.10"}) {
		t.Fatalf("unexpected A records after delete: err=%v addrs=%v", err, addrsAfter)
	}

	// Kill pelagod node 0; CoreDNS must keep serving over surviving 2/3 quorum.
	_ = procs[0].Process.Kill()
	_, _ = procs[0].Process.Wait()
	procs[0] = nil

	survivorCli, err := clientv3.New(clientv3.Config{
		Endpoints:   endpoints[1:],
		DialTimeout: 3 * time.Second,
	})
	if err != nil {
		t.Fatalf("connect surviving client: %v", err)
	}
	defer func() { _ = survivorCli.Close() }()
	if _, err := survivorCli.Put(ctx, "/skydns/local/pelago/svc/web/ep1",
		`{"host":"10.42.0.99","port":80,"ttl":30}`); err != nil {
		t.Fatalf("put web after failover: %v", err)
	}
	webAddrs, err := resolver.LookupHost(ctx, "web.svc.pelago.local")
	if err != nil || !slices.Equal(webAddrs, []string{"10.42.0.99"}) {
		t.Fatalf("CoreDNS LookupHost after node kill failed: err=%v addrs=%v", err, webAddrs)
	}
}
