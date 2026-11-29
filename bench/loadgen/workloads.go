package main

import (
	"context"
	"encoding/binary"
	"fmt"
	"math/rand"
	"sync"
	"sync/atomic"
	"time"

	pb "go.etcd.io/etcd/api/v3/etcdserverpb"
	"go.etcd.io/etcd/api/v3/mvccpb"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

const watchPrefix = "/bench/w/"
const watchRangeEnd = "/bench/w0"

type clientPool struct {
	conns  []*grpc.ClientConn
	kvs    []pb.KVClient
	watch  []pb.WatchClient
	leases []pb.LeaseClient
}

func dialPool(endpoints []string, conns int) (*clientPool, error) {
	if conns < len(endpoints) {
		conns = len(endpoints)
	}
	p := &clientPool{
		conns:  make([]*grpc.ClientConn, 0, conns),
		kvs:    make([]pb.KVClient, 0, conns),
		watch:  make([]pb.WatchClient, 0, conns),
		leases: make([]pb.LeaseClient, 0, conns),
	}
	for i := 0; i < conns; i++ {
		ep := endpoints[i%len(endpoints)]
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		conn, err := grpc.DialContext(
			ctx,
			ep,
			grpc.WithTransportCredentials(insecure.NewCredentials()),
			grpc.WithBlock(),
		)
		cancel()
		if err != nil {
			p.close()
			return nil, fmt.Errorf("dial %s: %w", ep, err)
		}
		p.conns = append(p.conns, conn)
		p.kvs = append(p.kvs, pb.NewKVClient(conn))
		p.watch = append(p.watch, pb.NewWatchClient(conn))
		p.leases = append(p.leases, pb.NewLeaseClient(conn))
	}
	return p, nil
}

func (p *clientPool) close() {
	for _, c := range p.conns {
		_ = c.Close()
	}
}

type leaseEntry struct {
	id        int64
	refreshAt time.Time
}

type leaseChurner struct {
	mu      sync.Mutex
	ring    []leaseEntry
	next    int
	ttlSec  int64
	seq     atomic.Uint64
}

func newLeaseChurner(slots int, ttlSec int64) *leaseChurner {
	if slots < 16 {
		slots = 16
	}
	if ttlSec < 2 {
		ttlSec = 2
	}
	return &leaseChurner{
		ring:   make([]leaseEntry, slots),
		ttlSec: ttlSec,
	}
}

func (lc *leaseChurner) doOp(
	ctx context.Context,
	kv pb.KVClient,
	lease pb.LeaseClient,
	key []byte,
	val []byte,
	rng *rand.Rand,
) error {
	step := lc.seq.Add(1)
	slotIdx := int(step) % len(lc.ring)
	now := time.Now()

	// Rotate slots roughly 40% into TTL so Puts never race expired leases while expired grants
	// still pile up naturally in the server's TTL wheel.
	lc.mu.Lock()
	entry := lc.ring[slotIdx]
	needGrant := entry.id == 0 || !now.Before(entry.refreshAt) || (step%5 == 0)
	lc.mu.Unlock()

	if needGrant {
		resp, err := lease.LeaseGrant(ctx, &pb.LeaseGrantRequest{TTL: lc.ttlSec})
		if err != nil {
			return err
		}
		refreshAfter := time.Duration(lc.ttlSec) * time.Second * 4 / 10
		if refreshAfter < 500*time.Millisecond {
			refreshAfter = 500 * time.Millisecond
		}
		lc.mu.Lock()
		lc.ring[slotIdx] = leaseEntry{id: resp.ID, refreshAt: time.Now().Add(refreshAfter)}
		lc.mu.Unlock()
		return nil
	}

	if rng.Intn(10) == 0 {
		lc.mu.Lock()
		revokeID := lc.ring[slotIdx].id
		if revokeID != 0 {
			lc.ring[slotIdx] = leaseEntry{}
		}
		lc.mu.Unlock()
		if revokeID != 0 {
			_, err := lease.LeaseRevoke(ctx, &pb.LeaseRevokeRequest{ID: revokeID})
			return err
		}
	}

	_, err := kv.Put(ctx, &pb.PutRequest{Key: key, Value: val, Lease: entry.id})
	return err
}

type watchFanout struct {
	mu       sync.Mutex
	latUs    []int64
	events   atomic.Int64
	errs     atomic.Int64
	cancel   context.CancelFunc
	wg       sync.WaitGroup
}

func startWatchFanout(
	pool *clientPool,
	watchers int,
	measureStart time.Time,
	stopAt time.Time,
) (*watchFanout, error) {
	ctx, cancel := context.WithCancel(context.Background())
	wf := &watchFanout{
		latUs:  make([]int64, 0, 100000),
		cancel: cancel,
	}
	if watchers <= 0 {
		return wf, nil
	}

	ready := make(chan error, watchers)
	for i := 0; i < watchers; i++ {
		wc := pool.watch[i%len(pool.watch)]
		wf.wg.Add(1)
		go func(client pb.WatchClient) {
			defer wf.wg.Done()
			stream, err := client.Watch(ctx)
			if err != nil {
				wf.errs.Add(1)
				ready <- err
				return
			}
			err = stream.Send(&pb.WatchRequest{
				RequestUnion: &pb.WatchRequest_CreateRequest{
					CreateRequest: &pb.WatchCreateRequest{
						Key:      []byte(watchPrefix),
						RangeEnd: []byte(watchRangeEnd),
					},
				},
			})
			if err != nil {
				wf.errs.Add(1)
				ready <- err
				return
			}
			created := false
			local := make([]int64, 0, 2048)
			for {
				resp, err := stream.Recv()
				if err != nil {
					if !created {
						ready <- err
					}
					break
				}
				if resp.Created && !created {
					created = true
					ready <- nil
					continue
				}
				if resp.Canceled {
					if !created {
						ready <- fmt.Errorf("watch canceled: %s", resp.CancelReason)
					}
					wf.errs.Add(1)
					break
				}
				recvAt := time.Now()
				if recvAt.Before(measureStart) || !recvAt.Before(stopAt) {
					continue
				}
				recvNs := recvAt.UnixNano()
				for _, ev := range resp.Events {
					if ev.Type != mvccpb.PUT || ev.Kv == nil || len(ev.Kv.Value) < 8 {
						continue
					}
					sentNs := int64(binary.BigEndian.Uint64(ev.Kv.Value[:8]))
					if sentNs <= 0 || sentNs > recvNs {
						continue
					}
					wf.events.Add(1)
					local = append(local, (recvNs-sentNs)/1000)
				}
			}
			wf.mu.Lock()
			wf.latUs = append(wf.latUs, local...)
			wf.mu.Unlock()
		}(wc)
	}

	deadline := time.After(15 * time.Second)
	for i := 0; i < watchers; i++ {
		select {
		case err := <-ready:
			if err != nil {
				cancel()
				wf.wg.Wait()
				return nil, fmt.Errorf("watch setup: %w", err)
			}
		case <-deadline:
			cancel()
			wf.wg.Wait()
			return nil, fmt.Errorf("watch setup timed out (%d/%d ready)", i, watchers)
		}
	}
	return wf, nil
}

func (wf *watchFanout) stop() ([]int64, int64, int64) {
	wf.cancel()
	wf.wg.Wait()
	return wf.latUs, wf.events.Load(), wf.errs.Load()
}

func watchKeyAndPayload(template []byte, seq uint64) ([]byte, []byte) {
	k := []byte(fmt.Sprintf("%s%06d", watchPrefix, seq%1024))
	n := len(template)
	if n < 16 {
		n = 16
	}
	buf := make([]byte, n)
	copy(buf, template)
	binary.BigEndian.PutUint64(buf[:8], uint64(time.Now().UnixNano()))
	return k, buf
}
