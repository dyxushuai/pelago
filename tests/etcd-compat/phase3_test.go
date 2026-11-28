package etcdcompat_test

import (
	"bytes"
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"errors"
	"fmt"
	"io"
	"math/big"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	pb "go.etcd.io/etcd/api/v3/etcdserverpb"
	"go.etcd.io/etcd/api/v3/v3rpc/rpctypes"
	clientv3 "go.etcd.io/etcd/client/v3"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
)

type testPKI struct {
	dir          string
	caPath       string
	serverCert   string
	serverKey    string
	clientCert   string
	clientKey    string
	untrustedCrt string
	untrustedKey string
	caPEM        []byte
	clientTLS    *tls.Config
	noCertTLS    *tls.Config
}

func generateTestPKI(t *testing.T) *testPKI {
	t.Helper()
	dir := t.TempDir()

	writePEM := func(name, blockType string, der []byte) string {
		p := filepath.Join(dir, name)
		b := pem.EncodeToMemory(&pem.Block{Type: blockType, Bytes: der})
		if err := os.WriteFile(p, b, 0o600); err != nil {
			t.Fatalf("write %s: %v", name, err)
		}
		return p
	}

	makeCA := func(cn string) (*x509.Certificate, *ecdsa.PrivateKey, []byte) {
		key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
		if err != nil {
			t.Fatalf("gen ca key: %v", err)
		}
		tmpl := &x509.Certificate{
			SerialNumber:          big.NewInt(1),
			Subject:               pkix.Name{CommonName: cn},
			NotBefore:             time.Now().Add(-time.Hour),
			NotAfter:              time.Now().Add(24 * time.Hour),
			KeyUsage:              x509.KeyUsageCertSign | x509.KeyUsageCRLSign,
			BasicConstraintsValid: true,
			IsCA:                  true,
		}
		der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, &key.PublicKey, key)
		if err != nil {
			t.Fatalf("create ca cert: %v", err)
		}
		cert, err := x509.ParseCertificate(der)
		if err != nil {
			t.Fatalf("parse ca cert: %v", err)
		}
		return cert, key, der
	}

	signLeaf := func(prefix, cn string, ca *x509.Certificate, caKey *ecdsa.PrivateKey, serial int64) (string, string) {
		key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
		if err != nil {
			t.Fatalf("gen leaf key: %v", err)
		}
		tmpl := &x509.Certificate{
			SerialNumber: big.NewInt(serial),
			Subject:      pkix.Name{CommonName: cn},
			NotBefore:    time.Now().Add(-time.Hour),
			NotAfter:     time.Now().Add(24 * time.Hour),
			KeyUsage:     x509.KeyUsageDigitalSignature | x509.KeyUsageKeyEncipherment,
			ExtKeyUsage:  []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth, x509.ExtKeyUsageClientAuth},
			IPAddresses:  []net.IP{net.ParseIP("127.0.0.1")},
			DNSNames:     []string{"localhost"},
		}
		der, err := x509.CreateCertificate(rand.Reader, tmpl, ca, &key.PublicKey, caKey)
		if err != nil {
			t.Fatalf("create leaf cert %s: %v", prefix, err)
		}
		keyDER, err := x509.MarshalECPrivateKey(key)
		if err != nil {
			t.Fatalf("marshal key: %v", err)
		}
		return writePEM(prefix+".crt", "CERTIFICATE", der), writePEM(prefix+".key", "EC PRIVATE KEY", keyDER)
	}

	caCert, caKey, caDER := makeCA("pelago-compat-ca")
	caPath := writePEM("ca.crt", "CERTIFICATE", caDER)
	caPEM := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: caDER})
	serverCert, serverKey := signLeaf("server", "pelago-server", caCert, caKey, 2)
	clientCert, clientKey := signLeaf("client", "pelago-client", caCert, caKey, 3)

	badCA, badCAKey, _ := makeCA("pelago-untrusted-ca")
	untrustedCrt, untrustedKey := signLeaf("untrusted", "evil", badCA, badCAKey, 4)

	pool := x509.NewCertPool()
	if !pool.AppendCertsFromPEM(caPEM) {
		t.Fatalf("append ca pem")
	}
	pair, err := tls.LoadX509KeyPair(clientCert, clientKey)
	if err != nil {
		t.Fatalf("load client keypair: %v", err)
	}

	return &testPKI{
		dir:          dir,
		caPath:       caPath,
		serverCert:   serverCert,
		serverKey:    serverKey,
		clientCert:   clientCert,
		clientKey:    clientKey,
		untrustedCrt: untrustedCrt,
		untrustedKey: untrustedKey,
		caPEM:        caPEM,
		clientTLS: &tls.Config{
			RootCAs:      pool,
			Certificates: []tls.Certificate{pair},
			MinVersion:   tls.VersionTLS12,
		},
		noCertTLS: &tls.Config{
			RootCAs:    pool,
			MinVersion: tls.VersionTLS12,
		},
	}
}

// pausingWatchStream intercepts the first Watch stream's RecvMsg after Created so Go
// client/v3's internal reader goroutine pauses long enough for pelagod to genuinely trigger
// slow-consumer eviction (codes.Unavailable), then unblocks so reconnect/recovery is verified.
type pausingWatchStream struct {
	grpc.ClientStream
	pauseAfterFirst bool
	seenFirst       atomic.Bool
	unblock         <-chan struct{}
	unavailCount    *atomic.Int32
}

func (s *pausingWatchStream) RecvMsg(m any) error {
	if s.pauseAfterFirst && s.seenFirst.Load() {
		<-s.unblock
	}
	err := s.ClientStream.RecvMsg(m)
	if err == nil {
		s.seenFirst.Store(true)
	} else if st, ok := status.FromError(err); ok && st.Code() == codes.Unavailable {
		s.unavailCount.Add(1)
	}
	return err
}

func newPausingWatchClient(t *testing.T, ep string) (*clientv3.Client, chan struct{}, *atomic.Int32) {
	t.Helper()
	unblock := make(chan struct{})
	var streamNum atomic.Int32
	var unavailCount atomic.Int32
	interceptor := func(
		ctx context.Context,
		desc *grpc.StreamDesc,
		cc *grpc.ClientConn,
		method string,
		streamer grpc.Streamer,
		opts ...grpc.CallOption,
	) (grpc.ClientStream, error) {
		cs, err := streamer(ctx, desc, cc, method, opts...)
		if err != nil {
			return nil, err
		}
		if strings.HasSuffix(method, "/Watch") {
			n := streamNum.Add(1)
			return &pausingWatchStream{
				ClientStream:    cs,
				pauseAfterFirst: n == 1,
				unblock:         unblock,
				unavailCount:    &unavailCount,
			}, nil
		}
		return cs, nil
	}
	cli, err := clientv3.New(clientv3.Config{
		Endpoints:   []string{ep},
		DialTimeout: 3 * time.Second,
		DialOptions: []grpc.DialOption{grpc.WithStreamInterceptor(interceptor)},
	})
	if err != nil {
		t.Fatalf("clientv3.New with interceptor: %v", err)
	}
	t.Cleanup(func() { _ = cli.Close() })
	return cli, unblock, &unavailCount
}

// TestGoClientV3SlowConsumerWatchRecovery verifies that slow-consumer eviction never emits
// Canceled{CompactRevision:0} (which Go client/v3 treats as a clean cancel with Err()==nil),
// and instead terminates the stream with Unavailable so client/v3 transparently reconnects
// and replays all missed events gap-free (or surfaces ErrCompacted if compacted).
func TestGoClientV3SlowConsumerWatchRecovery(t *testing.T) {
	bin := resolvePelagodBin(t)
	clientAddr := freeAddr(t)
	peerAddr := freeAddr(t)
	dataDir := t.TempDir()

	cmd := exec.Command(
		bin,
		"--id", "0",
		"--cluster", fmt.Sprintf("pelago-slow-%d", time.Now().UnixNano()),
		"--listen-client", clientAddr,
		"--listen-peer", peerAddr,
		"--peers", "0="+peerAddr,
		"--client-urls", "0=http://"+clientAddr,
		"--data-dir", dataDir,
		"--max-live-watch-queue", "1",
	)
	if err := cmd.Start(); err != nil {
		t.Fatalf("start pelagod: %v", err)
	}
	t.Cleanup(func() {
		_ = cmd.Process.Kill()
		_ = cmd.Wait()
	})

	ep := "http://" + clientAddr
	cli := newClient(t, ep)
	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {
		ctx, cancel := context.WithTimeout(context.Background(), 500*time.Millisecond)
		_, err := cli.Status(ctx, ep)
		cancel()
		if err == nil {
			break
		}
		time.Sleep(50 * time.Millisecond)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	// Part 1: Direct raw gRPC Watch stream stalled while 200 x 16 KiB puts saturate HTTP/2 +
	// server queue -> MUST terminate with codes.Unavailable and NEVER emit Canceled{CompactRevision:0}.
	rawConn, err := grpc.DialContext(ctx, clientAddr, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatalf("dial raw grpc: %v", err)
	}
	defer func() { _ = rawConn.Close() }()
	wstream, err := pb.NewWatchClient(rawConn).Watch(ctx)
	if err != nil {
		t.Fatalf("open raw watch stream: %v", err)
	}
	if err := wstream.Send(&pb.WatchRequest{
		RequestUnion: &pb.WatchRequest_CreateRequest{
			CreateRequest: &pb.WatchCreateRequest{
				Key:      []byte("/rawslow/"),
				RangeEnd: []byte(clientv3.GetPrefixRangeEnd("/rawslow/")),
			},
		},
	}); err != nil {
		t.Fatalf("send WatchCreateRequest: %v", err)
	}
	first, err := wstream.Recv()
	if err != nil || !first.Created {
		t.Fatalf("expected Created on raw watch stream: resp=%+v err=%v", first, err)
	}

	payload := strings.Repeat("x", 16384)
	for i := 0; i < 200; i++ {
		if _, err := cli.Put(ctx, fmt.Sprintf("/rawslow/%04d", i), payload); err != nil {
			t.Fatalf("put rawslow %d: %v", i, err)
		}
	}

	sawUnavailable := false
	for {
		resp, rerr := wstream.Recv()
		if rerr != nil {
			st, ok := status.FromError(rerr)
			if !ok || st.Code() != codes.Unavailable {
				t.Fatalf("expected codes.Unavailable on slow watch eviction, got %v", rerr)
			}
			sawUnavailable = true
			break
		}
		if resp.Canceled && resp.CompactRevision == 0 {
			t.Fatalf("server emitted forbidden Canceled{CompactRevision:0} on slow consumer: %+v", resp)
		}
	}
	if !sawUnavailable {
		t.Fatalf("raw slow watch stream never received codes.Unavailable")
	}

	// Part 2: Official Go client/v3 Watch forced into genuine slow-consumer eviction via a
	// RecvMsg-pausing stream interceptor: pelagod MUST evict with codes.Unavailable and
	// client/v3 MUST transparently reconnect and deliver all 200 keys gap-free with Err()==nil.
	wCli, unblock, unavailCount := newPausingWatchClient(t, ep)
	wctx, wcancel := context.WithCancel(ctx)
	defer wcancel()
	wch := wCli.Watch(wctx, "/burst/", clientv3.WithPrefix(), clientv3.WithCreatedNotify())
	if created := <-wch; !created.Created {
		t.Fatalf("expected Created event, got %+v", created)
	}

	const total = 200
	var wg sync.WaitGroup
	errCh := make(chan error, total)
	for w := 0; w < 4; w++ {
		wg.Add(1)
		go func(worker int) {
			defer wg.Done()
			for i := worker; i < total; i += 4 {
				if _, err := cli.Put(ctx, fmt.Sprintf("/burst/%04d", i), payload); err != nil {
					errCh <- err
					return
				}
			}
		}(w)
	}
	wg.Wait()
	close(errCh)
	for e := range errCh {
		t.Fatalf("concurrent burst put failed: %v", e)
	}
	// Release paused RecvMsg on stream #1 -> client/v3 hits Unavailable and reconnects gap-free!
	close(unblock)

	seen := make(map[string]struct{}, total)
	for len(seen) < total {
		select {
		case resp, ok := <-wch:
			if !ok {
				t.Fatalf("watch channel closed prematurely after %d/%d events", len(seen), total)
			}
			if resp.Canceled {
				t.Fatalf("unexpected watch cancel (err=%v compactRev=%d) after %d/%d events",
					resp.Err(), resp.CompactRevision, len(seen), total)
			}
			for _, ev := range resp.Events {
				seen[string(ev.Kv.Key)] = struct{}{}
			}
		case <-ctx.Done():
			t.Fatalf("timed out draining burst watcher (%d/%d events)", len(seen), total)
		}
	}
	if unavailCount.Load() < 1 {
		t.Fatalf("expected >=1 genuine codes.Unavailable slow-consumer eviction on client/v3 stream, got 0")
	}

	// Part 3: Forced slow-consumer eviction + Compaction while paused -> client/v3 MUST surface
	// ErrCompacted (never clean cancel with Err()==nil).
	cCli, unblockC, unavailC := newPausingWatchClient(t, ep)
	cctx, ccancel := context.WithCancel(ctx)
	defer ccancel()
	cch := cCli.Watch(cctx, "/slowcompact/", clientv3.WithPrefix(), clientv3.WithCreatedNotify())
	if created := <-cch; !created.Created {
		t.Fatalf("expected Created event for compact case, got %+v", created)
	}
	var lastCompactRev int64
	for i := 0; i < 200; i++ {
		pr, err := cli.Put(ctx, fmt.Sprintf("/slowcompact/%04d", i), payload)
		if err != nil {
			t.Fatalf("put slowcompact %d: %v", i, err)
		}
		lastCompactRev = pr.Header.Revision
	}
	if _, err := cli.Compact(ctx, lastCompactRev); err != nil {
		t.Fatalf("Compact(%d): %v", lastCompactRev, err)
	}
	close(unblockC)

	sawCompacted := false
	for !sawCompacted {
		select {
		case resp, ok := <-cch:
			if !ok {
				t.Fatalf("watch channel closed without surfacing ErrCompacted")
			}
			if resp.Canceled {
				if resp.CompactRevision != lastCompactRev || !errors.Is(resp.Err(), rpctypes.ErrCompacted) {
					t.Fatalf("expected ErrCompacted(%d) after slow-evict+compact, got compactRev=%d err=%v",
						lastCompactRev, resp.CompactRevision, resp.Err())
				}
				sawCompacted = true
			}
		case <-ctx.Done():
			t.Fatalf("timed out waiting for ErrCompacted after slow-evict+compact")
		}
	}
	if unavailC.Load() < 1 {
		t.Fatalf("expected >=1 codes.Unavailable eviction before ErrCompacted, got 0")
	}
}

// TestMTLSClusterSnapshotAlarmAndHealth verifies a 3-node mTLS (client + peer) cluster
// via Go client/v3: mTLS enforcement, Maintenance.Snapshot, Maintenance.Alarm, and HTTP health.
func TestMTLSClusterSnapshotAlarmAndHealth(t *testing.T) {
	pki := generateTestPKI(t)
	bin := resolvePelagodBin(t)
	clusterName := fmt.Sprintf("pelago-mtls-%d", time.Now().UnixNano())
	rootDir := t.TempDir()

	const size = 3
	clientAddrs := make([]string, size)
	peerAddrs := make([]string, size)
	healthAddrs := make([]string, size)
	peersParts := make([]string, size)
	clientParts := make([]string, size)
	for i := 0; i < size; i++ {
		clientAddrs[i] = freeAddr(t)
		peerAddrs[i] = freeAddr(t)
		healthAddrs[i] = freeAddr(t)
		peersParts[i] = fmt.Sprintf("%d=%s", i, peerAddrs[i])
		clientParts[i] = fmt.Sprintf("%d=https://%s", i, clientAddrs[i])
	}

	cmds := make([]*exec.Cmd, size)
	for i := 0; i < size; i++ {
		cmd := exec.Command(
			bin,
			"--id", fmt.Sprintf("%d", i),
			"--cluster", clusterName,
			"--listen-client", clientAddrs[i],
			"--listen-peer", peerAddrs[i],
			"--listen-health", healthAddrs[i],
			"--peers", strings.Join(peersParts, ","),
			"--client-urls", strings.Join(clientParts, ","),
			"--data-dir", filepath.Join(rootDir, fmt.Sprintf("node-%d", i)),
			"--cert-file", pki.serverCert,
			"--key-file", pki.serverKey,
			"--trusted-ca-file", pki.caPath,
			"--client-cert-auth",
			"--peer-cert-file", pki.serverCert,
			"--peer-key-file", pki.serverKey,
			"--peer-trusted-ca-file", pki.caPath,
			"--peer-client-cert-auth",
		)
		if err := cmd.Start(); err != nil {
			t.Fatalf("start mTLS node %d: %v", i, err)
		}
		cmds[i] = cmd
	}
	t.Cleanup(func() {
		for _, c := range cmds {
			if c != nil && c.Process != nil {
				_ = c.Process.Kill()
				_ = c.Wait()
			}
		}
	})

	endpoints := make([]string, size)
	for i := 0; i < size; i++ {
		endpoints[i] = "https://" + clientAddrs[i]
	}

	// Wait for all 3 mTLS nodes to report ready.
	cli, err := clientv3.New(clientv3.Config{
		Endpoints:   endpoints,
		DialTimeout: 3 * time.Second,
		TLS:         pki.clientTLS,
	})
	if err != nil {
		t.Fatalf("clientv3 mTLS connect: %v", err)
	}
	t.Cleanup(func() { _ = cli.Close() })

	deadline := time.Now().Add(15 * time.Second)
	for i := 0; i < size; i++ {
		ready := false
		for time.Now().Before(deadline) {
			ctx, cancel := context.WithTimeout(context.Background(), 500*time.Millisecond)
			st, stErr := cli.Status(ctx, endpoints[i])
			cancel()
			if stErr == nil && st.Leader != 0 {
				ready = true
				break
			}
			time.Sleep(50 * time.Millisecond)
		}
		if !ready {
			t.Fatalf("mTLS node %d did not become ready", i)
		}
	}

	// 1. Client without cert MUST be rejected by mTLS server.
	badCli, err := clientv3.New(clientv3.Config{
		Endpoints:   []string{endpoints[0]},
		DialTimeout: 1 * time.Second,
		TLS:         pki.noCertTLS,
	})
	if err == nil {
		bctx, bcancel := context.WithTimeout(context.Background(), 1500*time.Millisecond)
		_, berr := badCli.Status(bctx, endpoints[0])
		bcancel()
		_ = badCli.Close()
		if berr == nil {
			t.Fatalf("expected mTLS server to reject client without certificate")
		}
	}

	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	// 2. Write multi-chunk payload across mTLS peer mesh and stream Maintenance.Snapshot.
	bigVal := strings.Repeat("k8s-etcd-snapshot-", 4096)
	if _, err := cli.Put(ctx, "/mtls/big", bigVal); err != nil {
		t.Fatalf("mTLS put: %v", err)
	}
	snapReader, err := cli.Snapshot(ctx)
	if err != nil {
		t.Fatalf("Maintenance.Snapshot: %v", err)
	}
	snapBytes, err := io.ReadAll(snapReader)
	_ = snapReader.Close()
	if err != nil {
		t.Fatalf("read snapshot stream: %v", err)
	}
	if !bytes.HasPrefix(snapBytes, []byte("PLGSNAP\x04")) {
		t.Fatalf("snapshot missing PLGSNAP v4 header (len=%d)", len(snapBytes))
	}
	if len(snapBytes) <= 64*1024 {
		t.Fatalf("expected multi-chunk snapshot > 64 KiB, got %d bytes", len(snapBytes))
	}

	// 3. Maintenance.Alarm ACTIVATE (raw gRPC) -> AlarmList -> AlarmDisarm via Go client/v3.
	conn, err := grpc.DialContext(
		ctx,
		clientAddrs[0],
		grpc.WithTransportCredentials(credentials.NewTLS(pki.clientTLS)),
	)
	if err != nil {
		t.Fatalf("raw mTLS grpc dial: %v", err)
	}
	defer func() { _ = conn.Close() }()
	rawMaint := pb.NewMaintenanceClient(conn)
	actResp, err := rawMaint.Alarm(ctx, &pb.AlarmRequest{
		Action:   pb.AlarmRequest_ACTIVATE,
		MemberID: 0,
		Alarm:    pb.AlarmType_NOSPACE,
	})
	if err != nil || len(actResp.Alarms) != 1 || actResp.Alarms[0].Alarm != pb.AlarmType_NOSPACE {
		t.Fatalf("Alarm ACTIVATE failed: resp=%+v err=%v", actResp, err)
	}

	listResp, err := cli.AlarmList(ctx)
	if err != nil || len(listResp.Alarms) != 1 {
		t.Fatalf("AlarmList failed: resp=%+v err=%v", listResp, err)
	}

	disarmResp, err := cli.AlarmDisarm(ctx, &clientv3.AlarmMember{
		MemberID: listResp.Alarms[0].MemberID,
		Alarm:    pb.AlarmType_NOSPACE,
	})
	if err != nil || len(disarmResp.Alarms) != 1 {
		t.Fatalf("AlarmDisarm failed: resp=%+v err=%v", disarmResp, err)
	}
	listAfter, err := cli.AlarmList(ctx)
	if err != nil || len(listAfter.Alarms) != 0 {
		t.Fatalf("expected 0 alarms after disarm, got %+v err=%v", listAfter, err)
	}

	// 4. HTTP /health, /livez, /readyz endpoints on all 3 nodes.
	httpCli := &http.Client{Timeout: 3 * time.Second}
	for i := 0; i < size; i++ {
		for _, tc := range []struct {
			path string
			want string
		}{
			{"/health", `"health":"true"`},
			{"/health?serializable=true", `"health":"true"`},
			{"/livez", "ok"},
			{"/readyz", "ok"},
		} {
			resp, err := httpCli.Get("http://" + healthAddrs[i] + tc.path)
			if err != nil {
				t.Fatalf("GET %s on node %d: %v", tc.path, i, err)
			}
			body, _ := io.ReadAll(resp.Body)
			_ = resp.Body.Close()
			if resp.StatusCode != http.StatusOK || !strings.Contains(string(body), tc.want) {
				t.Fatalf("GET %s on node %d: status=%d body=%q", tc.path, i, resp.StatusCode, body)
			}
		}
	}

	// 5. Standalone pelagoctl mTLS snapshot CLI test (when binary is built alongside pelagod).
	ctlBin := os.Getenv("PELAGOCTL_BIN")
	if ctlBin == "" {
		cand := filepath.Join(filepath.Dir(bin), "pelagoctl")
		if _, statErr := os.Stat(cand); statErr == nil {
			ctlBin = cand
		}
	}
	if ctlBin != "" {
		snapOut := filepath.Join(rootDir, "cli-snapshot.bin")
		out, err := exec.Command(
			ctlBin,
			"--endpoint", endpoints[0],
			"--cacert", pki.caPath,
			"--cert", pki.clientCert,
			"--key", pki.clientKey,
			"snapshot", snapOut,
		).CombinedOutput()
		if err != nil {
			t.Fatalf("pelagoctl mTLS snapshot failed: %v\n%s", err, out)
		}
		raw, err := os.ReadFile(snapOut)
		if err != nil || !bytes.HasPrefix(raw, []byte("PLGSNAP\x04")) || len(raw) <= 64*1024 {
			t.Fatalf("pelagoctl snapshot output invalid: len=%d err=%v", len(raw), err)
		}
		// Misconfigured http:// + --cacert must fail cleanly.
		if badOut, badErr := exec.Command(
			ctlBin,
			"--endpoint", "http://"+clientAddrs[0],
			"--cacert", pki.caPath,
			"status",
		).CombinedOutput(); badErr == nil {
			t.Fatalf("expected pelagoctl http:// + --cacert to fail, got ok: %s", badOut)
		}
	}
}
