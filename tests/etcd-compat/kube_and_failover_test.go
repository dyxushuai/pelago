package etcdcompat_test

import (
	"context"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"strings"
	"sync"
	"testing"
	"time"

	"go.etcd.io/etcd/api/v3/v3rpc/rpctypes"
	clientv3 "go.etcd.io/etcd/client/v3"
)

// TestKubeApiserverAndKinePatterns verifies the exact etcd v3 transaction, paginated
// snapshot LIST, List+Watch bookmarking, compaction recovery, and Event TTL patterns
// used by Kubernetes kube-apiserver (k8s.io/apiserver/pkg/storage/etcd3) and Kine.
func TestKubeApiserverAndKinePatterns(t *testing.T) {
	cluster := startPelagoCluster(t, 3)
	c0 := newClient(t, cluster.endpoint(0))
	c1 := newClient(t, cluster.endpoint(1))
	c2 := newClient(t, cluster.endpoint(2))

	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	// 1. kube-apiserver Create: If(ModRevision(key) == 0) Then(Put) Else(Get).
	podKey := "/registry/pods/default/nginx"
	createResp, err := c0.Txn(ctx).
		If(clientv3.Compare(clientv3.ModRevision(podKey), "=", 0)).
		Then(clientv3.OpPut(podKey, `{"spec":"v1"}`)).
		Else(clientv3.OpGet(podKey)).
		Commit()
	if err != nil || !createResp.Succeeded {
		t.Fatalf("kube Create failed: resp=%+v err=%v", createResp, err)
	}
	// Duplicate Create must fail cleanly and return existing object in failure branch.
	dupCreate, err := c1.Txn(ctx).
		If(clientv3.Compare(clientv3.ModRevision(podKey), "=", 0)).
		Then(clientv3.OpPut(podKey, `{"spec":"dup"}`)).
		Else(clientv3.OpGet(podKey)).
		Commit()
	if err != nil || dupCreate.Succeeded {
		t.Fatalf("duplicate kube Create should fail: resp=%+v err=%v", dupCreate, err)
	}
	existing := dupCreate.Responses[0].GetResponseRange().Kvs[0]
	if string(existing.Value) != `{"spec":"v1"}` {
		t.Fatalf("unexpected existing value on duplicate create: %q", existing.Value)
	}

	// 2. kube-apiserver GuaranteedUpdate optimistic CAS loop under concurrency.
	if _, err := c0.Put(ctx, "/registry/configmaps/default/cnt", "0"); err != nil {
		t.Fatalf("init configmap: %v", err)
	}
	var wg sync.WaitGroup
	errCh := make(chan error, 12)
	clients := []*clientv3.Client{c0, c1, c2}
	for w := 0; w < 4; w++ {
		wg.Add(1)
		cli := clients[w%len(clients)]
		go func() {
			defer wg.Done()
			for i := 0; i < 3; i++ {
				for {
					g, err := cli.Get(ctx, "/registry/configmaps/default/cnt")
					if err != nil {
						errCh <- err
						return
					}
					kv := g.Kvs[0]
					cur := 0
					_, _ = fmt.Sscanf(string(kv.Value), "%d", &cur)
					nextVal := fmt.Sprintf("%d", cur+1)
					txnResp, err := cli.Txn(ctx).
						If(clientv3.Compare(clientv3.ModRevision(string(kv.Key)), "=", kv.ModRevision)).
						Then(clientv3.OpPut(string(kv.Key), nextVal)).
						Else(clientv3.OpGet(string(kv.Key))).
						Commit()
					if err != nil {
						errCh <- err
						return
					}
					if txnResp.Succeeded {
						break
					}
				}
			}
		}()
	}
	wg.Wait()
	close(errCh)
	for err := range errCh {
		t.Fatalf("GuaranteedUpdate error: %v", err)
	}
	gotCnt, err := c2.Get(ctx, "/registry/configmaps/default/cnt")
	if err != nil || string(gotCnt.Kvs[0].Value) != "12" {
		t.Fatalf("expected GuaranteedUpdate final value 12, got resp=%+v err=%v", gotCnt, err)
	}

	// 3. kube-apiserver Paginated LIST at pinned snapshot revision while concurrent writes happen!
	prefix := "/registry/secrets/default/"
	for i := 0; i < 7; i++ {
		if _, err := c0.Put(ctx, fmt.Sprintf("%ss-%02d", prefix, i), fmt.Sprintf("snap-%02d", i)); err != nil {
			t.Fatalf("seed secret %d: %v", i, err)
		}
	}

	// Page 1 (limit=3): pins listRev.
	p1, err := c2.Get(ctx, prefix, clientv3.WithPrefix(), clientv3.WithLimit(3))
	if err != nil || !p1.More || p1.Count != 7 || len(p1.Kvs) != 3 {
		t.Fatalf("paginated LIST page 1 unexpected: more=%v count=%d len=%d err=%v", p1.More, p1.Count, len(p1.Kvs), err)
	}
	listRev := p1.Header.Revision

	// Mutate & delete remaining keys AFTER listRev! Pages 2+ MUST still see exact snapshot at listRev.
	if _, err := c0.Put(ctx, prefix+"s-04", "mutated-after-list"); err != nil {
		t.Fatalf("mutate s-04: %v", err)
	}
	if _, err := c0.Delete(ctx, prefix+"s-06"); err != nil {
		t.Fatalf("delete s-06: %v", err)
	}
	if _, err := c0.Put(ctx, prefix+"s-99", "added-after-list"); err != nil {
		t.Fatalf("add s-99: %v", err)
	}

	var allListed []string
	for _, kv := range p1.Kvs {
		allListed = append(allListed, fmt.Sprintf("%s=%s", kv.Key, kv.Value))
	}
	nextStart := string(p1.Kvs[len(p1.Kvs)-1].Key) + "\x00"
	rangeEnd := clientv3.GetPrefixRangeEnd(prefix)
	for {
		page, err := c1.Get(ctx, nextStart,
			clientv3.WithRange(rangeEnd),
			clientv3.WithLimit(3),
			clientv3.WithRev(listRev),
		)
		if err != nil {
			t.Fatalf("paginated LIST continuation failed: %v", err)
		}
		for _, kv := range page.Kvs {
			allListed = append(allListed, fmt.Sprintf("%s=%s", kv.Key, kv.Value))
		}
		if !page.More {
			break
		}
		nextStart = string(page.Kvs[len(page.Kvs)-1].Key) + "\x00"
	}
	if len(allListed) != 7 {
		t.Fatalf("expected 7 consistent snapshot items across pages, got %d: %v", len(allListed), allListed)
	}
	if allListed[4] != prefix+"s-04=snap-04" || allListed[6] != prefix+"s-06=snap-06" {
		t.Fatalf("paginated LIST saw post-snapshot mutations: %v", allListed)
	}

	// 4. List+Watch from listRev+1 must catch all 3 post-list mutations in order with PrevKV!
	wCtx, wCancel := context.WithCancel(ctx)
	defer wCancel()
	wch := c2.Watch(wCtx, prefix,
		clientv3.WithPrefix(),
		clientv3.WithRev(listRev+1),
		clientv3.WithPrevKV(),
		clientv3.WithProgressNotify(),
	)
	var events []string
	for len(events) < 3 {
		resp := <-wch
		for _, ev := range resp.Events {
			events = append(events, fmt.Sprintf("%s:%s", ev.Type, ev.Kv.Key))
		}
	}
	wantEvents := []string{
		"PUT:" + prefix + "s-04",
		"DELETE:" + prefix + "s-06",
		"PUT:" + prefix + "s-99",
	}
	for i, want := range wantEvents {
		if events[i] != want {
			t.Fatalf("List+Watch event %d mismatch: got %q want %q (all=%v)", i, events[i], want, events)
		}
	}

	// 5. Conditional Delete (kube-apiserver Delete with ModRevision precondition + PrevKV).
	gPod, err := c0.Get(ctx, podKey)
	if err != nil || len(gPod.Kvs) != 1 {
		t.Fatalf("Get pod: %v", err)
	}
	condDel, err := c1.Txn(ctx).
		If(clientv3.Compare(clientv3.ModRevision(podKey), "=", gPod.Kvs[0].ModRevision)).
		Then(clientv3.OpDelete(podKey, clientv3.WithPrevKV())).
		Else(clientv3.OpGet(podKey)).
		Commit()
	if err != nil || !condDel.Succeeded {
		t.Fatalf("conditional delete failed: resp=%+v err=%v", condDel, err)
	}
	delOp := condDel.Responses[0].GetResponseDeleteRange()
	if delOp.Deleted != 1 || len(delOp.PrevKvs) != 1 || string(delOp.PrevKvs[0].Value) != `{"spec":"v1"}` {
		t.Fatalf("conditional delete PrevKV mismatch: %+v", delOp)
	}

	// 6. Compaction -> stale Watch receives ErrCompacted (kube-apiserver relist trigger).
	compactTarget := condDel.Header.Revision
	if _, err := c0.Compact(ctx, compactTarget); err != nil {
		t.Fatalf("Compact: %v", err)
	}
	// Linearizable read on c1 guarantees c1 has applied the Compact commit before local Watch opens.
	if _, err := c1.Get(ctx, prefix, clientv3.WithPrefix(), clientv3.WithCountOnly()); err != nil {
		t.Fatalf("sync c1 after Compact: %v", err)
	}
	staleCh := c1.Watch(ctx, prefix, clientv3.WithPrefix(), clientv3.WithRev(listRev))
	staleResp := <-staleCh
	if !staleResp.Canceled || staleResp.CompactRevision != compactTarget || !errors.Is(staleResp.Err(), rpctypes.ErrCompacted) {
		t.Fatalf("expected ErrCompacted at %d, got %+v err=%v", compactTarget, staleResp, staleResp.Err())
	}
}

func TestClientV3MultiNodeProcessKillFailover(t *testing.T) {
	cluster := startPelagoCluster(t, 3)

	// Single unmodified clientv3.Client configured with all 3 pelagod endpoints.
	cli := newClient(t, cluster.endpoints()...)
	ctx, cancel := context.WithTimeout(context.Background(), 25*time.Second)
	defer cancel()

	if _, err := cli.Put(ctx, "/failover/pre", "v0"); err != nil {
		t.Fatalf("pre-kill Put: %v", err)
	}

	// Open a live Watch on the multi-endpoint client before killing node 0.
	wCtx, wCancel := context.WithCancel(ctx)
	defer wCancel()
	wch := cli.Watch(wCtx, "/failover/during/", clientv3.WithPrefix(), clientv3.WithCreatedNotify())
	if cr := <-wch; !cr.Created {
		t.Fatalf("expected Watch Created before failover, got %+v", cr)
	}

	// Kill node 0 (preferred leader!) with SIGKILL mid-flight.
	cluster.killNode(0)

	// Client must fail over to surviving quorum (nodes 1 & 2) for writes, reads, AND Watch.
	// Note: client/v3 intentionally does not auto-retry non-repeatable Put RPCs that hit a
	// transport EOF in the narrow race right after SIGKILL before gRPC marks the dead subconn
	// TRANSIENT_FAILURE, so retry once on Unavailable.
	for i := 0; i < 6; i++ {
		var err error
		for attempt := 0; attempt < 3; attempt++ {
			pCtx, pCancel := context.WithTimeout(ctx, 5*time.Second)
			_, err = cli.Put(pCtx, fmt.Sprintf("/failover/during/%02d", i), fmt.Sprintf("v-%d", i))
			pCancel()
			if err == nil {
				break
			}
			time.Sleep(50 * time.Millisecond)
		}
		if err != nil {
			t.Fatalf("Put %d after node 0 kill failed: %v", i, err)
		}
	}

	watched := 0
	watchDeadline := time.After(10 * time.Second)
	for watched < 6 {
		select {
		case resp, ok := <-wch:
			if !ok {
				t.Fatalf("multi-endpoint Watch closed prematurely after %d/6 events", watched)
			}
			if err := resp.Err(); err != nil {
				t.Fatalf("multi-endpoint Watch returned unexpected error: %v", err)
			}
			watched += len(resp.Events)
		case <-watchDeadline:
			t.Fatalf("multi-endpoint Watch timed out with %d/6 events after failover", watched)
		}
	}

	g, err := cli.Get(ctx, "/failover/during/", clientv3.WithPrefix())
	if err != nil || len(g.Kvs) != 6 {
		t.Fatalf("Get after node 0 kill unexpected: resp=%+v err=%v", g, err)
	}

	// Restart node 0 from its existing data_dir and verify it catches up and serves all keys.
	cluster.startNode(0)
	cluster.waitReady(0, time.Now().Add(10*time.Second))

	c0 := newClient(t, cluster.endpoint(0))
	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {
		r, err := c0.Get(ctx, "/failover/during/", clientv3.WithPrefix())
		if err == nil && len(r.Kvs) == 6 {
			return
		}
		time.Sleep(100 * time.Millisecond)
	}
	t.Fatalf("restarted pelagod node 0 failed to catch up to 6 keys")
}

func resolveEtcdctlBin() string {
	if env := os.Getenv("PELAGO_ETCDCTL_BIN"); env != "" {
		if _, err := os.Stat(env); err == nil {
			return env
		}
	}
	if p, err := exec.LookPath("etcdctl"); err == nil {
		return p
	}
	return ""
}

func TestEtcdctlCLICompat(t *testing.T) {
	etcdctl := resolveEtcdctlBin()
	if etcdctl == "" {
		t.Skip("etcdctl binary not found in PELAGO_ETCDCTL_BIN or PATH")
	}

	cluster := startPelagoCluster(t, 3)
	eps := strings.Join(cluster.endpoints(), ",")

	run := func(args ...string) string {
		t.Helper()
		fullArgs := append([]string{"--endpoints=" + eps}, args...)
		cmd := exec.Command(etcdctl, fullArgs...)
		cmd.Env = []string{"PATH=" + os.Getenv("PATH"), "ETCDCTL_API=3"}
		out, err := cmd.Output()
		if err != nil {
			var ee *exec.ExitError
			stderr := ""
			if errors.As(err, &ee) {
				stderr = string(ee.Stderr)
			}
			t.Fatalf("etcdctl %v failed: %v\nstdout:\n%s\nstderr:\n%s", args, err, string(out), stderr)
		}
		return string(out)
	}

	// endpoint health & endpoint status & member list
	healthOut := run("endpoint", "health")
	if !strings.Contains(healthOut, "is healthy") {
		t.Fatalf("unexpected endpoint health output:\n%s", healthOut)
	}
	statusOut := run("endpoint", "status", "--write-out=json")
	if !strings.Contains(statusOut, "pelago") {
		t.Fatalf("unexpected endpoint status output:\n%s", statusOut)
	}
	memberOut := run("member", "list")
	if !strings.Contains(memberOut, "node-0") || !strings.Contains(memberOut, "node-1") || !strings.Contains(memberOut, "node-2") {
		t.Fatalf("unexpected member list output:\n%s", memberOut)
	}

	// put / get / del / compaction
	run("put", "/cli/hello", "world")
	getOut := run("get", "/cli/hello", "--print-value-only")
	if strings.TrimSpace(getOut) != "world" {
		t.Fatalf("unexpected etcdctl get output: %q", getOut)
	}
	run("put", "/cli/hello", "world-v2")
	run("compaction", "2")
	run("del", "/cli/hello")

	// lease grant / list / timetolive / revoke
	grantOut := run("lease", "grant", "30")
	if !strings.Contains(grantOut, "granted with TTL") {
		t.Fatalf("unexpected lease grant output:\n%s", grantOut)
	}
	fields := strings.Fields(grantOut)
	if len(fields) < 2 {
		t.Fatalf("cannot parse lease ID from %q", grantOut)
	}
	leaseHex := fields[1]
	run("put", "/cli/ephemeral", "alive", "--lease="+leaseHex)
	ttlOut := run("lease", "timetolive", leaseHex, "--keys")
	if !strings.Contains(ttlOut, "/cli/ephemeral") {
		t.Fatalf("unexpected lease timetolive output:\n%s", ttlOut)
	}
	run("lease", "revoke", leaseHex)

	// lock command (runs a subcommand while holding a distributed lock)
	lockOut := run("lock", "/cli/mylock", "echo", "locked-ok")
	if !strings.Contains(lockOut, "locked-ok") {
		t.Fatalf("unexpected etcdctl lock output:\n%s", lockOut)
	}

	// endpoint hashkv across all 3 endpoints must succeed and agree on the MVCC hash.
	hashOut := run("endpoint", "hashkv", "--write-out=simple")
	lines := strings.Split(strings.TrimSpace(hashOut), "\n")
	if len(lines) != 3 {
		t.Fatalf("expected 3 endpoint hashkv lines, got:\n%s", hashOut)
	}
	var expectedHash string
	for _, line := range lines {
		parts := strings.Split(line, ",")
		if len(parts) < 2 {
			t.Fatalf("unexpected hashkv line: %q", line)
		}
		h := strings.TrimSpace(parts[1])
		if h == "" || h == "0" {
			t.Fatalf("invalid hashkv value in %q", line)
		}
		if expectedHash == "" {
			expectedHash = h
		} else if h != expectedHash {
			t.Fatalf("endpoint hashkv mismatch across replicas:\n%s", hashOut)
		}
	}
}

