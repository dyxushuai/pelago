package etcdcompat_test

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"

	pb "go.etcd.io/etcd/api/v3/etcdserverpb"
	"go.etcd.io/etcd/api/v3/v3rpc/rpctypes"
	clientv3 "go.etcd.io/etcd/client/v3"
	"go.etcd.io/etcd/client/v3/concurrency"
	"go.etcd.io/etcd/client/v3/naming/endpoints"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

func TestClientV3ClusterStatusAndSync(t *testing.T) {
	cluster := startPelagoCluster(t, 3)

	// Start connected to node 0 only, then Sync() must discover all 3 endpoints via MemberList.
	cli := newClient(t, cluster.endpoint(0))
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	ml, err := cli.MemberList(ctx)
	if err != nil {
		t.Fatalf("MemberList failed: %v", err)
	}
	if ml.Header.ClusterId == 0 {
		t.Fatalf("expected non-zero cluster_id in MemberList header")
	}
	if ml.Header.MemberId == 0 {
		t.Fatalf("expected non-zero member_id in MemberList header")
	}
	if len(ml.Members) != 3 {
		t.Fatalf("expected 3 members, got %d", len(ml.Members))
	}

	seenIDs := make(map[uint64]bool)
	for _, m := range ml.Members {
		if m.ID == 0 {
			t.Fatalf("member %q has zero ID", m.Name)
		}
		if seenIDs[m.ID] {
			t.Fatalf("duplicate member ID %d", m.ID)
		}
		seenIDs[m.ID] = true
		if len(m.ClientURLs) == 0 || len(m.PeerURLs) == 0 {
			t.Fatalf("member %q missing URLs: client=%v peer=%v", m.Name, m.ClientURLs, m.PeerURLs)
		}
	}

	if err := cli.Sync(ctx); err != nil {
		t.Fatalf("Sync failed: %v", err)
	}
	if len(cli.Endpoints()) != 3 {
		t.Fatalf("expected Sync to populate 3 endpoints, got %v", cli.Endpoints())
	}

	for _, ep := range cluster.endpoints() {
		st, err := cli.Status(ctx, ep)
		if err != nil {
			t.Fatalf("Status(%s) failed: %v", ep, err)
		}
		if st.Header.ClusterId == 0 || st.Header.MemberId == 0 {
			t.Fatalf("Status(%s) returned zero header IDs: %+v", ep, st.Header)
		}
		if st.Leader == 0 || !seenIDs[st.Leader] {
			t.Fatalf("Status(%s) leader=%d not a valid non-zero cluster member %v", ep, st.Leader, seenIDs)
		}
		if len(st.Errors) != 0 {
			t.Fatalf("Status(%s) unexpected errors: %v", ep, st.Errors)
		}
	}

	alarms, err := cli.AlarmList(ctx)
	if err != nil {
		t.Fatalf("AlarmList failed: %v", err)
	}
	if len(alarms.Alarms) != 0 {
		t.Fatalf("expected no alarms, got %+v", alarms.Alarms)
	}

	// Maintenance.HashKV must return identical non-zero hashes across all 3 replicas.
	if _, err := cli.Put(ctx, "/hashkv/seed", "value"); err != nil {
		t.Fatalf("Put /hashkv/seed: %v", err)
	}
	var refHash uint32
	for idx, ep := range cluster.endpoints() {
		h, err := cli.HashKV(ctx, ep, 0)
		if err != nil {
			t.Fatalf("HashKV(%s) failed: %v", ep, err)
		}
		if h.Hash == 0 {
			t.Fatalf("HashKV(%s) returned zero hash", ep)
		}
		if idx == 0 {
			refHash = h.Hash
		} else if h.Hash != refHash {
			t.Fatalf("HashKV mismatch on %s: got %d, want %d", ep, h.Hash, refHash)
		}
	}
}

func TestClientV3KVRangeTxnCompactAndTypedErrors(t *testing.T) {
	cluster := startPelagoCluster(t, 3)
	c0 := newClient(t, cluster.endpoint(0))
	c1 := newClient(t, cluster.endpoint(1))
	c2 := newClient(t, cluster.endpoint(2))

	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	// Put, update with WithPrevKV, linearizable cross-node Get, historical Get.
	p1, err := c0.Put(ctx, "/kv/a", "v1")
	if err != nil {
		t.Fatalf("Put v1: %v", err)
	}
	p2, err := c1.Put(ctx, "/kv/a", "v2", clientv3.WithPrevKV())
	if err != nil {
		t.Fatalf("Put v2: %v", err)
	}
	if p2.PrevKv == nil || string(p2.PrevKv.Value) != "v1" {
		t.Fatalf("expected PrevKv=v1, got %+v", p2.PrevKv)
	}

	g2, err := c2.Get(ctx, "/kv/a")
	if err != nil || len(g2.Kvs) != 1 || string(g2.Kvs[0].Value) != "v2" {
		t.Fatalf("cross-node Get failed: resp=%+v err=%v", g2, err)
	}
	if g2.Kvs[0].CreateRevision != p1.Header.Revision || g2.Kvs[0].ModRevision != p2.Header.Revision || g2.Kvs[0].Version != 2 {
		t.Fatalf("unexpected MVCC metadata: %+v", g2.Kvs[0])
	}

	hist, err := c2.Get(ctx, "/kv/a", clientv3.WithRev(p1.Header.Revision))
	if err != nil || len(hist.Kvs) != 1 || string(hist.Kvs[0].Value) != "v1" {
		t.Fatalf("historical Get failed: resp=%+v err=%v", hist, err)
	}

	// Range sorting, limit, keys_only, count_only, serializable.
	for _, pair := range [][2]string{{"/sort/1", "c"}, {"/sort/2", "a"}, {"/sort/3", "b"}} {
		if _, err := c0.Put(ctx, pair[0], pair[1]); err != nil {
			t.Fatalf("Put %s: %v", pair[0], err)
		}
	}
	sorted, err := c1.Get(ctx, "/sort/",
		clientv3.WithPrefix(),
		clientv3.WithSort(clientv3.SortByValue, clientv3.SortAscend),
		clientv3.WithLimit(2),
	)
	if err != nil {
		t.Fatalf("sorted Get: %v", err)
	}
	if !sorted.More || sorted.Count != 3 || len(sorted.Kvs) != 2 {
		t.Fatalf("unexpected paginated Get: more=%v count=%d len=%d", sorted.More, sorted.Count, len(sorted.Kvs))
	}
	if string(sorted.Kvs[0].Key) != "/sort/2" || string(sorted.Kvs[1].Key) != "/sort/3" {
		t.Fatalf("unexpected value sort order: %q, %q", sorted.Kvs[0].Key, sorted.Kvs[1].Key)
	}

	cnt, err := c2.Get(ctx, "/sort/", clientv3.WithPrefix(), clientv3.WithCountOnly())
	if err != nil || cnt.Count != 3 || len(cnt.Kvs) != 0 {
		t.Fatalf("count_only Get failed: resp=%+v err=%v", cnt, err)
	}

	keysOnly, err := c2.Get(ctx, "/sort/", clientv3.WithPrefix(), clientv3.WithKeysOnly())
	if err != nil || len(keysOnly.Kvs) != 3 || len(keysOnly.Kvs[0].Value) != 0 {
		t.Fatalf("keys_only Get failed: resp=%+v err=%v", keysOnly, err)
	}

	// Delete with PrevKV.
	delResp, err := c0.Delete(ctx, "/sort/1", clientv3.WithPrevKV())
	if err != nil || delResp.Deleted != 1 || len(delResp.PrevKvs) != 1 || string(delResp.PrevKvs[0].Value) != "c" {
		t.Fatalf("Delete WithPrevKV failed: resp=%+v err=%v", delResp, err)
	}

	// Compact and verify exact rpctypes typed errors!
	if _, err := c0.Compact(ctx, p2.Header.Revision); err != nil {
		t.Fatalf("Compact: %v", err)
	}
	if _, err := c1.Get(ctx, "/kv/a", clientv3.WithRev(p1.Header.Revision)); !errors.Is(err, rpctypes.ErrCompacted) {
		t.Fatalf("expected rpctypes.ErrCompacted, got %v", err)
	}
	if _, err := c1.Get(ctx, "/kv/a", clientv3.WithRev(p2.Header.Revision+1000)); !errors.Is(err, rpctypes.ErrFutureRev) {
		t.Fatalf("expected rpctypes.ErrFutureRev, got %v", err)
	}
	if _, err := c0.Put(ctx, "", "x"); !errors.Is(err, rpctypes.ErrEmptyKey) {
		t.Fatalf("expected rpctypes.ErrEmptyKey, got %v", err)
	}
	if _, err := c0.Put(ctx, "/kv/a", "val", clientv3.WithIgnoreValue()); !errors.Is(err, rpctypes.ErrValueProvided) {
		t.Fatalf("expected rpctypes.ErrValueProvided, got %v", err)
	}
	if _, err := c0.Put(ctx, "/kv/a", "", clientv3.WithLease(123), clientv3.WithIgnoreLease()); !errors.Is(err, rpctypes.ErrLeaseProvided) {
		t.Fatalf("expected rpctypes.ErrLeaseProvided, got %v", err)
	}
	if _, err := c0.Put(ctx, "/missing-ignore", "", clientv3.WithIgnoreValue()); !errors.Is(err, rpctypes.ErrKeyNotFound) {
		t.Fatalf("expected rpctypes.ErrKeyNotFound, got %v", err)
	}
	if _, err := c0.Txn(ctx).Then(clientv3.OpPut("/dup", "1"), clientv3.OpPut("/dup", "2")).Commit(); !errors.Is(err, rpctypes.ErrDuplicateKey) {
		t.Fatalf("expected rpctypes.ErrDuplicateKey, got %v", err)
	}
	if _, err := c0.Put(ctx, "/bad-lease", "v", clientv3.WithLease(999999)); !errors.Is(err, rpctypes.ErrLeaseNotFound) {
		t.Fatalf("expected rpctypes.ErrLeaseNotFound, got %v", err)
	}

	if _, err := c0.Defragment(ctx, cluster.endpoint(0)); err != nil {
		t.Fatalf("Defragment: %v", err)
	}
}

func TestClientV3WatchMultiplexingProgressAndCompaction(t *testing.T) {
	cluster := startPelagoCluster(t, 3)
	c0 := newClient(t, cluster.endpoint(0))
	c1 := newClient(t, cluster.endpoint(1))

	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	r1, err := c0.Put(ctx, "/w/k1", "v1")
	if err != nil {
		t.Fatalf("Put /w/k1: %v", err)
	}
	r2, err := c0.Put(ctx, "/w/k1", "v2")
	if err != nil {
		t.Fatalf("Put /w/k1 v2: %v", err)
	}

	// Watch with CreatedNotify + PrevKV + ProgressNotify + historical replay from r1.
	wCtx, wCancel := context.WithCancel(ctx)
	defer wCancel()
	wch := c1.Watch(wCtx, "/w/",
		clientv3.WithPrefix(),
		clientv3.WithRev(r1.Header.Revision),
		clientv3.WithPrevKV(),
		clientv3.WithCreatedNotify(),
		clientv3.WithProgressNotify(),
	)

	first := <-wch
	if !first.Created {
		t.Fatalf("expected Created notification first, got %+v", first)
	}
	lastHdrRev := first.Header.Revision
	if lastHdrRev < r2.Header.Revision {
		t.Fatalf("Created Header.Revision %d < latest put rev %d", lastHdrRev, r2.Header.Revision)
	}

	var seenVals []string
	for len(seenVals) < 2 {
		resp := <-wch
		if resp.Header.Revision < lastHdrRev {
			t.Fatalf("Watch Header.Revision regressed from %d to %d during historical replay", lastHdrRev, resp.Header.Revision)
		}
		lastHdrRev = resp.Header.Revision
		for _, ev := range resp.Events {
			seenVals = append(seenVals, string(ev.Kv.Value))
			if string(ev.Kv.Value) == "v2" && (ev.PrevKv == nil || string(ev.PrevKv.Value) != "v1") {
				t.Fatalf("expected PrevKv=v1 on v2 event, got %+v", ev.PrevKv)
			}
		}
	}
	if seenVals[0] != "v1" || seenVals[1] != "v2" {
		t.Fatalf("unexpected historical watch values: %v", seenVals)
	}

	// Second watcher on same client (multiplexed) with FilterPut.
	delCh := c1.Watch(wCtx, "/w/", clientv3.WithPrefix(), clientv3.WithFilterPut(), clientv3.WithPrevKV(), clientv3.WithCreatedNotify())
	if cr := <-delCh; !cr.Created {
		t.Fatalf("expected Created on delCh")
	}

	if _, err := c0.Put(ctx, "/w/k2", "live"); err != nil {
		t.Fatalf("Put /w/k2: %v", err)
	}
	if _, err := c0.Delete(ctx, "/w/k2"); err != nil {
		t.Fatalf("Delete /w/k2: %v", err)
	}

	// delCh must ONLY see the Delete event (Put suppressed by FilterPut).
	var gotDel bool
	for !gotDel {
		resp := <-delCh
		for _, ev := range resp.Events {
			if ev.Type == clientv3.EventTypePut {
				t.Fatalf("FilterPut watcher unexpectedly received PUT event: %+v", ev)
			}
			if ev.Type == clientv3.EventTypeDelete && string(ev.Kv.Key) == "/w/k2" {
				if ev.PrevKv == nil || string(ev.PrevKv.Value) != "live" {
					t.Fatalf("expected PrevKv=live on delete event, got %+v", ev.PrevKv)
				}
				gotDel = true
			}
		}
	}

	// Explicit RequestProgress must broadcast IsProgressNotify() on active watchers.
	if err := c1.RequestProgress(wCtx); err != nil {
		t.Fatalf("RequestProgress: %v", err)
	}
	progDeadline := time.After(3 * time.Second)
	gotProg := false
	for !gotProg {
		select {
		case resp := <-wch:
			if resp.IsProgressNotify() && resp.Header.Revision >= r2.Header.Revision {
				gotProg = true
			}
		case <-progDeadline:
			t.Fatalf("timed out waiting for RequestProgress notification")
		}
	}

	// Compaction cancels historical watch with rpctypes.ErrCompacted (both on c0 and on follower c1).
	if _, err := c0.Compact(ctx, r2.Header.Revision); err != nil {
		t.Fatalf("Compact: %v", err)
	}
	// Linearizable read on c1 guarantees c1's local apply loop has applied the Compact slot.
	if _, err := c1.Get(ctx, "/w/k1"); err != nil {
		t.Fatalf("linearizable Get on c1 after Compact: %v", err)
	}
	for idx, cli := range []*clientv3.Client{c0, c1} {
		compCh := cli.Watch(ctx, "/w/k1", clientv3.WithRev(r1.Header.Revision))
		compResp := <-compCh
		if !compResp.Canceled || compResp.CompactRevision != r2.Header.Revision || !errors.Is(compResp.Err(), rpctypes.ErrCompacted) {
			t.Fatalf("client %d expected ErrCompacted cancel at rev %d, got canceled=%v compact=%d err=%v",
				idx, r2.Header.Revision, compResp.Canceled, compResp.CompactRevision, compResp.Err())
		}
	}

	// Raw gRPC per-stream watch_id namespace test: two streams both request watch_id = 99.
	conn, err := grpc.DialContext(ctx, cluster.nodes[0].clientAddr, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatalf("grpc dial: %v", err)
	}
	defer func() { _ = conn.Close() }()
	rawWatch := pb.NewWatchClient(conn)

	s1, err := rawWatch.Watch(ctx)
	if err != nil {
		t.Fatalf("raw stream 1: %v", err)
	}
	s2, err := rawWatch.Watch(ctx)
	if err != nil {
		t.Fatalf("raw stream 2: %v", err)
	}
	for idx, s := range []pb.Watch_WatchClient{s1, s2} {
		if err := s.Send(&pb.WatchRequest{
			RequestUnion: &pb.WatchRequest_CreateRequest{
				CreateRequest: &pb.WatchCreateRequest{
					Key:     []byte(fmt.Sprintf("/raw/%d", idx)),
					WatchId: 99,
				},
			},
		}); err != nil {
			t.Fatalf("send create on stream %d: %v", idx, err)
		}
		resp, err := s.Recv()
		if err != nil || !resp.Created || resp.Canceled || resp.WatchId != 99 {
			t.Fatalf("stream %d expected WatchId=99 created, got resp=%+v err=%v", idx, resp, err)
		}
	}
}

func TestClientV3LeaseKeepAliveRevokeAndExpiry(t *testing.T) {
	cluster := startPelagoCluster(t, 3)
	c0 := newClient(t, cluster.endpoint(0))
	c1 := newClient(t, cluster.endpoint(1))

	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	// 1. Oversized Lease TTL must return typed ErrLeaseTTLTooLarge (not crash the cluster!).
	if _, err := c0.Grant(ctx, 9_000_000_001); !errors.Is(err, rpctypes.ErrLeaseTTLTooLarge) {
		t.Fatalf("expected ErrLeaseTTLTooLarge, got %v", err)
	}

	// 2. Grant TTL=2s, KeepAlive for 2.5s -> key MUST stay alive past initial TTL.
	grant, err := c0.Grant(ctx, 2)
	if err != nil {
		t.Fatalf("Grant: %v", err)
	}
	if _, err := c0.Put(ctx, "/lease/alive", "yes", clientv3.WithLease(grant.ID)); err != nil {
		t.Fatalf("Put with lease: %v", err)
	}

	ttlResp, err := c1.TimeToLive(ctx, grant.ID, clientv3.WithAttachedKeys())
	if err != nil || ttlResp.GrantedTTL != 2 || len(ttlResp.Keys) != 1 || string(ttlResp.Keys[0]) != "/lease/alive" {
		t.Fatalf("TimeToLive unexpected: resp=%+v err=%v", ttlResp, err)
	}

	kaCtx, kaCancel := context.WithCancel(ctx)
	kaCh, err := c1.KeepAlive(kaCtx, grant.ID)
	if err != nil {
		t.Fatalf("KeepAlive: %v", err)
	}
	// Drain keepalive replies for 2.6 seconds (longer than 2s TTL).
	keepUntil := time.After(2600 * time.Millisecond)
	renewals := 0
	for {
		select {
		case ka, ok := <-kaCh:
			if !ok || ka == nil {
				t.Fatalf("KeepAlive stream closed prematurely after %d renewals", renewals)
			}
			renewals++
		case <-keepUntil:
			goto doneKeepAlive
		}
	}
doneKeepAlive:
	if renewals == 0 {
		t.Fatalf("expected at least 1 keepalive response")
	}
	g, err := c0.Get(ctx, "/lease/alive")
	if err != nil || len(g.Kvs) != 1 {
		t.Fatalf("key expired despite active KeepAlive: resp=%+v err=%v", g, err)
	}

	// Stop KeepAlive -> key MUST expire automatically!
	kaCancel()
	expDeadline := time.Now().Add(6 * time.Second)
	for time.Now().Before(expDeadline) {
		g, err := c1.Get(ctx, "/lease/alive")
		if err == nil && len(g.Kvs) == 0 {
			break
		}
		time.Sleep(100 * time.Millisecond)
	}
	if g, err := c0.Get(ctx, "/lease/alive"); err != nil || len(g.Kvs) != 0 {
		t.Fatalf("expected key to expire after KeepAlive stopped, got resp=%+v err=%v", g, err)
	}

	// 2. Explicit Revoke deletes attached key immediately.
	g2, err := c0.Grant(ctx, 30)
	if err != nil {
		t.Fatalf("Grant 2: %v", err)
	}
	if _, err := c0.Put(ctx, "/lease/revoked", "bye", clientv3.WithLease(g2.ID)); err != nil {
		t.Fatalf("Put 2: %v", err)
	}
	if _, err := c1.Revoke(ctx, g2.ID); err != nil {
		t.Fatalf("Revoke: %v", err)
	}
	if r, err := c0.Get(ctx, "/lease/revoked"); err != nil || len(r.Kvs) != 0 {
		t.Fatalf("expected revoked key gone, got resp=%+v err=%v", r, err)
	}
}

func TestClientV3ConcurrencyLockElectionAndSTM(t *testing.T) {
	cluster := startPelagoCluster(t, 3)
	c0 := newClient(t, cluster.endpoint(0))
	c1 := newClient(t, cluster.endpoint(1))
	c2 := newClient(t, cluster.endpoint(2))

	ctx, cancel := context.WithTimeout(context.Background(), 45*time.Second)
	defer cancel()

	// 1. concurrency.Mutex: Lock, TryLock contention, Unlock handoff.
	s0, err := concurrency.NewSession(c0, concurrency.WithTTL(10))
	if err != nil {
		t.Fatalf("NewSession 0: %v", err)
	}
	defer func() { _ = s0.Close() }()
	s1, err := concurrency.NewSession(c1, concurrency.WithTTL(10))
	if err != nil {
		t.Fatalf("NewSession 1: %v", err)
	}
	defer func() { _ = s1.Close() }()

	m0 := concurrency.NewMutex(s0, "/conc/lock")
	m1 := concurrency.NewMutex(s1, "/conc/lock")

	if err := m0.Lock(ctx); err != nil {
		t.Fatalf("m0.Lock: %v", err)
	}
	if err := m1.TryLock(ctx); !errors.Is(err, concurrency.ErrLocked) {
		t.Fatalf("expected ErrLocked from m1.TryLock, got %v", err)
	}

	acquired := make(chan error, 1)
	go func() {
		acquired <- m1.Lock(ctx)
	}()
	select {
	case err := <-acquired:
		t.Fatalf("m1 acquired lock while m0 still held it (err=%v)", err)
	case <-time.After(150 * time.Millisecond):
	}

	if err := m0.Unlock(ctx); err != nil {
		t.Fatalf("m0.Unlock: %v", err)
	}
	select {
	case err := <-acquired:
		if err != nil {
			t.Fatalf("m1.Lock after m0.Unlock failed: %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatalf("m1.Lock timed out after m0.Unlock")
	}
	if err := m1.Unlock(ctx); err != nil {
		t.Fatalf("m1.Unlock: %v", err)
	}

	// 2. concurrency.Election: Campaign, Leader, Proclaim, Observe, Resign -> handoff.
	e0 := concurrency.NewElection(s0, "/conc/elect")
	e1 := concurrency.NewElection(s1, "/conc/elect")

	if err := e0.Campaign(ctx, "leader-0"); err != nil {
		t.Fatalf("e0.Campaign: %v", err)
	}
	ldr, err := e1.Leader(ctx)
	if err != nil || string(ldr.Kvs[0].Value) != "leader-0" {
		t.Fatalf("Leader unexpected: resp=%+v err=%v", ldr, err)
	}

	obsCtx, obsCancel := context.WithCancel(ctx)
	defer obsCancel()
	obsCh := e1.Observe(obsCtx)
	if firstObs := <-obsCh; string(firstObs.Kvs[0].Value) != "leader-0" {
		t.Fatalf("Observe initial leader mismatch: %q", firstObs.Kvs[0].Value)
	}

	if err := e0.Proclaim(ctx, "leader-0-proclaimed"); err != nil {
		t.Fatalf("Proclaim: %v", err)
	}
	if nextObs := <-obsCh; string(nextObs.Kvs[0].Value) != "leader-0-proclaimed" {
		t.Fatalf("Observe proclaim mismatch: %q", nextObs.Kvs[0].Value)
	}

	camp1Done := make(chan error, 1)
	go func() {
		camp1Done <- e1.Campaign(ctx, "leader-1")
	}()
	time.Sleep(150 * time.Millisecond)
	if err := e0.Resign(ctx); err != nil {
		t.Fatalf("e0.Resign: %v", err)
	}
	if err := <-camp1Done; err != nil {
		t.Fatalf("e1.Campaign after resign: %v", err)
	}
	ldr2, err := e0.Leader(ctx)
	if err != nil || string(ldr2.Kvs[0].Value) != "leader-1" {
		t.Fatalf("expected leader-1 after handoff, got resp=%+v err=%v", ldr2, err)
	}
	_ = e1.Resign(ctx)

	// 3. concurrency.NewSTM: 5 goroutines * 4 increments = exact 20 with zero lost updates!
	if _, err := c0.Put(ctx, "/stm/counter", "0"); err != nil {
		t.Fatalf("init stm counter: %v", err)
	}
	clients := []*clientv3.Client{c0, c1, c2}
	var wg sync.WaitGroup
	errCh := make(chan error, 20)
	for g := 0; g < 5; g++ {
		wg.Add(1)
		cli := clients[g%len(clients)]
		go func() {
			defer wg.Done()
			for step := 0; step < 4; step++ {
				_, err := concurrency.NewSTM(cli, func(s concurrency.STM) error {
					cur := 0
					_, _ = fmt.Sscanf(s.Get("/stm/counter"), "%d", &cur)
					s.Put("/stm/counter", fmt.Sprintf("%d", cur+1))
					return nil
				}, concurrency.WithAbortContext(ctx))
				if err != nil {
					errCh <- err
					return
				}
			}
		}()
	}
	wg.Wait()
	close(errCh)
	for err := range errCh {
		t.Fatalf("STM error: %v", err)
	}
	final, err := c2.Get(ctx, "/stm/counter")
	if err != nil || len(final.Kvs) != 1 || string(final.Kvs[0].Value) != "20" {
		t.Fatalf("expected STM counter == 20, got resp=%+v err=%v", final, err)
	}
}

func TestClientV3NamingServiceDiscovery(t *testing.T) {
	cluster := startPelagoCluster(t, 3)
	c0 := newClient(t, cluster.endpoint(0))
	c1 := newClient(t, cluster.endpoint(1))

	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	mgr0, err := endpoints.NewManager(c0, "services/payments")
	if err != nil {
		t.Fatalf("NewManager 0: %v", err)
	}
	mgr1, err := endpoints.NewManager(c1, "services/payments")
	if err != nil {
		t.Fatalf("NewManager 1: %v", err)
	}

	watchCtx, watchCancel := context.WithCancel(ctx)
	defer watchCancel()
	wch, err := mgr1.NewWatchChannel(watchCtx)
	if err != nil {
		t.Fatalf("NewWatchChannel: %v", err)
	}

	// Register an ephemeral endpoint with a 2s lease and a static endpoint.
	lease, err := c0.Grant(ctx, 2)
	if err != nil {
		t.Fatalf("Grant: %v", err)
	}
	ep1Key := "services/payments/inst-1"
	ep2Key := "services/payments/inst-2"

	if err := mgr0.AddEndpoint(ctx, ep1Key, endpoints.Endpoint{Addr: "10.0.0.1:8080"}, clientv3.WithLease(lease.ID)); err != nil {
		t.Fatalf("AddEndpoint 1: %v", err)
	}
	if err := mgr0.AddEndpoint(ctx, ep2Key, endpoints.Endpoint{Addr: "10.0.0.2:8080"}); err != nil {
		t.Fatalf("AddEndpoint 2: %v", err)
	}

	listed, err := mgr1.List(ctx)
	if err != nil || len(listed) != 2 {
		t.Fatalf("List unexpected: %+v err=%v", listed, err)
	}
	if listed[ep1Key].Addr != "10.0.0.1:8080" || listed[ep2Key].Addr != "10.0.0.2:8080" {
		t.Fatalf("unexpected endpoint metadata: %+v", listed)
	}

	// Observe Add events and subsequent automatic Delete event when inst-1's lease expires!
	seenAdd1, seenAdd2, seenDel1 := false, false, false
	deadline := time.After(8 * time.Second)
	for !(seenAdd1 && seenAdd2 && seenDel1) {
		select {
		case ups := <-wch:
			for _, u := range ups {
				switch {
				case u.Op == endpoints.Add && u.Key == ep1Key:
					seenAdd1 = true
				case u.Op == endpoints.Add && u.Key == ep2Key:
					seenAdd2 = true
				case u.Op == endpoints.Delete && u.Key == ep1Key:
					seenDel1 = true
				}
			}
		case <-deadline:
			t.Fatalf("timed out waiting for naming updates: add1=%v add2=%v del1=%v", seenAdd1, seenAdd2, seenDel1)
		}
	}
}
