package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"math"
	"math/rand"
	"os"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	pb "go.etcd.io/etcd/api/v3/etcdserverpb"
)

type result struct {
	System       string  `json:"system"`
	Scenario     string  `json:"scenario"`
	Mode         string  `json:"mode"`
	Op           string  `json:"op"`
	Region       string  `json:"region,omitempty"`
	Repeat       int     `json:"repeat"`
	OfferedRate  int     `json:"offered_rate"`
	DurationSec  float64 `json:"duration_s"`
	Completed    int64   `json:"completed"`
	Errors       int64   `json:"errors"`
	Unanswered   int64   `json:"unanswered"`
	Throughput   float64 `json:"throughput_ops"`
	MeanUs       float64 `json:"mean_us"`
	P50Us        int64   `json:"p50_us"`
	P95Us        int64   `json:"p95_us"`
	P99Us        int64   `json:"p99_us"`
	P999Us       int64   `json:"p999_us"`
	MaxUs        int64   `json:"max_us"`
	LongestGapMs int64   `json:"longest_gap_ms"`
	DegradedMs   int64   `json:"degraded_ms"`
	WatchEvents  int64   `json:"watch_events,omitempty"`
	WatchErrors  int64   `json:"watch_errors,omitempty"`
	WatchP50Us   int64   `json:"watch_p50_us,omitempty"`
	WatchP95Us   int64   `json:"watch_p95_us,omitempty"`
	WatchP99Us   int64   `json:"watch_p99_us,omitempty"`
	WatchP999Us  int64   `json:"watch_p999_us,omitempty"`
}

func doOp(
	ctx context.Context,
	kv pb.KVClient,
	lease pb.LeaseClient,
	churn *leaseChurner,
	op string,
	key, val []byte,
	rng *rand.Rand,
) error {
	switch op {
	case "put":
		_, err := kv.Put(ctx, &pb.PutRequest{Key: key, Value: val})
		return err
	case "watch-fanout":
		_, err := kv.Put(ctx, &pb.PutRequest{Key: key, Value: val})
		return err
	case "lease-churn":
		return churn.doOp(ctx, kv, lease, key, val, rng)
	case "range":
		_, err := kv.Range(ctx, &pb.RangeRequest{Key: key})
		return err
	case "txn-put":
		_, err := kv.Txn(ctx, &pb.TxnRequest{
			Compare: []*pb.Compare{{
				Target: pb.Compare_MOD,
				Result: pb.Compare_GREATER,
				Key:    key,
				TargetUnion: &pb.Compare_ModRevision{
					ModRevision: -1,
				},
			}},
			Success: []*pb.RequestOp{{
				Request: &pb.RequestOp_RequestPut{
					RequestPut: &pb.PutRequest{Key: key, Value: val},
				},
			}},
		})
		return err
	default:
		return fmt.Errorf("unsupported op %q", op)
	}
}

func preloadKeys(kvs []pb.KVClient, keySpace int, val []byte) error {
	sem := make(chan struct{}, 64)
	var wg sync.WaitGroup
	errCh := make(chan error, 1)
	for i := 0; i < keySpace; i++ {
		sem <- struct{}{}
		wg.Add(1)
		cli := kvs[i%len(kvs)]
		k := []byte(fmt.Sprintf("/bench/k/%06d", i))
		go func(c pb.KVClient, key []byte) {
			defer wg.Done()
			defer func() { <-sem }()
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			_, err := c.Put(ctx, &pb.PutRequest{Key: key, Value: val})
			cancel()
			if err != nil {
				select {
				case errCh <- err:
				default:
				}
			}
		}(cli, k)
	}
	wg.Wait()
	select {
	case err := <-errCh:
		return err
	default:
		return nil
	}
}

func percentile(sorted []int64, p float64) int64 {
	if len(sorted) == 0 {
		return 0
	}
	idx := int(math.Ceil(p/100.0*float64(len(sorted)))) - 1
	if idx < 0 {
		idx = 0
	}
	if idx >= len(sorted) {
		idx = len(sorted) - 1
	}
	return sorted[idx]
}

func faultImpact(compOffsetMs []int64, faultFromMs, totalMs int64, offeredPerSec int) (int64, int64) {
	if faultFromMs < 0 || totalMs <= faultFromMs {
		return 0, 0
	}
	after := make([]int64, 0, len(compOffsetMs))
	for _, ms := range compOffsetMs {
		if ms >= faultFromMs && ms <= totalMs {
			after = append(after, ms)
		}
	}
	sort.Slice(after, func(i, j int) bool { return after[i] < after[j] })

	longestGap := int64(0)
	prev := faultFromMs
	for _, ms := range after {
		if gap := ms - prev; gap > longestGap {
			longestGap = gap
		}
		prev = ms
	}
	if tail := totalMs - prev; tail > longestGap {
		longestGap = tail
	}

	stepMs := int64(250)
	steps := int((totalMs - faultFromMs + stepMs - 1) / stepMs)
	buckets := make([]int, steps)
	for _, ms := range after {
		idx := int((ms - faultFromMs) / stepMs)
		if idx >= 0 && idx < steps {
			buckets[idx]++
		}
	}
	threshold := float64(offeredPerSec) * 0.25 * 0.80
	var degradedMs int64
	for _, c := range buckets {
		if float64(c) < threshold {
			degradedMs += stepMs
		}
	}
	return longestGap, degradedMs
}

func main() {
	system := flag.String("system", "pelago", "system label")
	scenario := flag.String("scenario", "steady", "scenario label")
	region := flag.String("region", "", "optional region label")
	repeat := flag.Int("repeat", 1, "repeat number")
	endpointsFlag := flag.String("endpoints", "127.0.0.1:2379", "comma-separated host:port endpoints")
	mode := flag.String("mode", "steady", "steady or open")
	op := flag.String("op", "put", "put, range, txn-put, mixed, watch-fanout, or lease-churn")
	readRatio := flag.Float64("read-ratio", 0.0, "fraction of range ops when op=mixed")
	conns := flag.Int("conns", 16, "gRPC TCP connections")
	clients := flag.Int("clients", 64, "concurrent closed-loop workers (steady mode)")
	rate := flag.Int("rate", 5000, "offered ops/s (open mode)")
	maxInFlight := flag.Int("max-in-flight", 4096, "max concurrent requests in open mode")
	keySpace := flag.Int("key-space", 1024, "number of distinct keys")
	prefillKeys := flag.Int("prefill-keys", 0, "keys to populate before warmup (defaults to key-space for range/mixed)")
	valSize := flag.Int("val-size", 256, "value size in bytes")
	watchers := flag.Int("watchers", 200, "concurrent watch streams when op=watch-fanout")
	leaseTTL := flag.Int64("lease-ttl", 4, "lease TTL seconds when op=lease-churn")
	warmup := flag.Duration("warmup", 2*time.Second, "warmup duration")
	duration := flag.Duration("duration", 10*time.Second, "measurement duration")
	reqTimeout := flag.Duration("req-timeout", 5*time.Second, "per-request timeout")
	startAtMs := flag.Int64("start-at-ms", 0, "optional unix epoch ms to start run")
	faultAt := flag.Duration("fault-at", -1*time.Second, "offset from measure start where fault hits")
	seed := flag.Int64("seed", 42, "RNG seed")
	flag.Parse()

	endpoints := strings.Split(*endpointsFlag, ",")
	pool, err := dialPool(endpoints, *conns)
	if err != nil {
		fmt.Fprintf(os.Stderr, "dial error: %v\n", err)
		os.Exit(1)
	}
	defer pool.close()
	kvs := pool.kvs
	leases := pool.leases
	churn := newLeaseChurner(64, *leaseTTL)

	val := make([]byte, *valSize)
	for i := range val {
		val[i] = byte('a' + (i % 26))
	}
	keys := make([][]byte, *keySpace)
	for i := 0; i < *keySpace; i++ {
		keys[i] = []byte(fmt.Sprintf("/bench/k/%06d", i))
	}

	preCount := *prefillKeys
	if preCount == 0 && (*op == "range" || *op == "mixed") {
		preCount = *keySpace
	}
	if preCount > 0 {
		if err := preloadKeys(kvs, preCount, val); err != nil {
			fmt.Fprintf(os.Stderr, "preload error: %v\n", err)
			os.Exit(1)
		}
	}

	if *startAtMs > 0 {
		if d := time.Until(time.UnixMilli(*startAtMs)); d > 0 {
			time.Sleep(d)
		}
	}

	var wf *watchFanout
	start := time.Now()
	measureStart := start.Add(*warmup)
	stopAt := measureStart.Add(*duration)
	if *op == "watch-fanout" {
		wf, err = startWatchFanout(pool, *watchers, measureStart, stopAt)
		if err != nil {
			fmt.Fprintf(os.Stderr, "watch-fanout error: %v\n", err)
			os.Exit(1)
		}
		start = time.Now()
		measureStart = start.Add(*warmup)
		stopAt = measureStart.Add(*duration)
	}

	var (
		latMu       sync.Mutex
		latencies   = make([]int64, 0, 200000)
		compOffsets = make([]int64, 0, 200000)
		completed   atomic.Int64
		errCount    atomic.Int64
		unanswered  atomic.Int64
		watchSeq    atomic.Uint64
		elapsed     time.Duration
	)

	if *mode == "steady" {
		var wg sync.WaitGroup
		for w := 0; w < *clients; w++ {
			wg.Add(1)
			go func(id int) {
				defer wg.Done()
				rng := rand.New(rand.NewSource(*seed + int64(id+1)))
				cli := kvs[id%len(kvs)]
				leaseCli := leases[id%len(leases)]
				localLats := make([]int64, 0, 4096)
				for {
					now := time.Now()
					if !now.Before(stopAt) {
						break
					}
					k := keys[rng.Intn(*keySpace)]
					payload := val
					curOp := *op
					if curOp == "watch-fanout" {
						k, payload = watchKeyAndPayload(val, watchSeq.Add(1))
					} else if curOp == "mixed" {
						if rng.Float64() < *readRatio {
							curOp = "range"
						} else {
							curOp = "put"
						}
					}
					t0 := time.Now()
					ctx, cancel := context.WithTimeout(context.Background(), *reqTimeout)
					err := doOp(ctx, cli, leaseCli, churn, curOp, k, payload, rng)
					cancel()
					t1 := time.Now()
					if !t0.Before(measureStart) && t0.Before(stopAt) {
						if err != nil {
							errCount.Add(1)
						} else {
							completed.Add(1)
							localLats = append(localLats, t1.Sub(t0).Microseconds())
						}
					}
				}
				latMu.Lock()
				latencies = append(latencies, localLats...)
				latMu.Unlock()
			}(w)
		}
		wg.Wait()
		elapsed = *duration
	} else {
		totalDur := *warmup + *duration
		totalReqs := int(float64(*rate) * totalDur.Seconds())
		intervalNs := 1e9 / float64(*rate)
		sem := make(chan struct{}, *maxInFlight)

		var wg sync.WaitGroup
		rng := rand.New(rand.NewSource(*seed))
		for i := 0; i < totalReqs; i++ {
			sched := start.Add(time.Duration(float64(i) * intervalNs))
			if d := time.Until(sched); d > 0 {
				time.Sleep(d)
			}
			inWindow := !sched.Before(measureStart) && sched.Before(stopAt)
			select {
			case sem <- struct{}{}:
			default:
				if inWindow {
					unanswered.Add(1)
				}
				continue
			}

			cli := kvs[i%len(kvs)]
			leaseCli := leases[i%len(leases)]
			k := keys[rng.Intn(*keySpace)]
			payload := val
			curOp := *op
			if curOp == "watch-fanout" {
				k, payload = watchKeyAndPayload(val, watchSeq.Add(1))
			} else if curOp == "mixed" {
				if rng.Float64() < *readRatio {
					curOp = "range"
				} else {
					curOp = "put"
				}
			}

			wg.Add(1)
			go func(scheduled time.Time, record bool, c pb.KVClient, l pb.LeaseClient, opName string, key, body []byte, r *rand.Rand) {
				defer wg.Done()
				defer func() { <-sem }()
				ctx, cancel := context.WithTimeout(context.Background(), *reqTimeout)
				err := doOp(ctx, c, l, churn, opName, key, body, r)
				cancel()
				done := time.Now()
				latUs := done.Sub(scheduled).Microseconds()
				if record {
					if err != nil {
						errCount.Add(1)
					} else {
						completed.Add(1)
						offMs := done.Sub(measureStart).Milliseconds()
						latMu.Lock()
						latencies = append(latencies, latUs)
						if *faultAt >= 0 {
							compOffsets = append(compOffsets, offMs)
						}
						latMu.Unlock()
					}
				}
			}(sched, inWindow, cli, leaseCli, curOp, k, payload, rng)
		}
		wg.Wait()
		elapsed = *duration
	}

	var watchEvents, watchErrors, watchP50, watchP95, watchP99, watchP999 int64
	if wf != nil {
		var watchLats []int64
		watchLats, watchEvents, watchErrors = wf.stop()
		sort.Slice(watchLats, func(i, j int) bool { return watchLats[i] < watchLats[j] })
		watchP50 = percentile(watchLats, 50)
		watchP95 = percentile(watchLats, 95)
		watchP99 = percentile(watchLats, 99)
		watchP999 = percentile(watchLats, 99.9)
	}

	sort.Slice(latencies, func(i, j int) bool { return latencies[i] < latencies[j] })
	var sum int64
	for _, v := range latencies {
		sum += v
	}
	meanUs := 0.0
	if len(latencies) > 0 {
		meanUs = float64(sum) / float64(len(latencies))
	}
	maxUs := int64(0)
	if len(latencies) > 0 {
		maxUs = latencies[len(latencies)-1]
	}

	longestGapMs, degradedMs := int64(0), int64(0)
	if *mode != "steady" && *faultAt >= 0 {
		longestGapMs, degradedMs = faultImpact(compOffsets, faultAt.Milliseconds(), duration.Milliseconds(), *rate)
	}

	res := result{
		System:       *system,
		Scenario:     *scenario,
		Mode:         *mode,
		Op:           *op,
		Region:       *region,
		Repeat:       *repeat,
		OfferedRate:  *rate,
		DurationSec:  elapsed.Seconds(),
		Completed:    completed.Load(),
		Errors:       errCount.Load(),
		Unanswered:   unanswered.Load(),
		Throughput:   float64(completed.Load()) / elapsed.Seconds(),
		MeanUs:       math.Round(meanUs*10) / 10,
		P50Us:        percentile(latencies, 50),
		P95Us:        percentile(latencies, 95),
		P99Us:        percentile(latencies, 99),
		P999Us:       percentile(latencies, 99.9),
		MaxUs:        maxUs,
		LongestGapMs: longestGapMs,
		DegradedMs:   degradedMs,
		WatchEvents:  watchEvents,
		WatchErrors:  watchErrors,
		WatchP50Us:   watchP50,
		WatchP95Us:   watchP95,
		WatchP99Us:   watchP99,
		WatchP999Us:  watchP999,
	}
	if *mode == "steady" {
		res.OfferedRate = 0
	}
	enc, _ := json.Marshal(res)
	fmt.Println(string(enc))
}
