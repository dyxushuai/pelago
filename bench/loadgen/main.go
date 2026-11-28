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
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

type result struct {
	System      string  `json:"system"`
	Scenario    string  `json:"scenario"`
	Mode        string  `json:"mode"`
	Op          string  `json:"op"`
	OfferedRate int     `json:"offered_rate"`
	DurationSec float64 `json:"duration_s"`
	Completed   int64   `json:"completed"`
	Errors      int64   `json:"errors"`
	Unanswered  int64   `json:"unanswered"`
	Throughput  float64 `json:"throughput_ops"`
	MeanUs      float64 `json:"mean_us"`
	P50Us       int64   `json:"p50_us"`
	P95Us       int64   `json:"p95_us"`
	P99Us       int64   `json:"p99_us"`
	P999Us      int64   `json:"p999_us"`
	MaxUs       int64   `json:"max_us"`
}

func dialPool(endpoints []string, conns int) ([]*grpc.ClientConn, []pb.KVClient, error) {
	cc := make([]*grpc.ClientConn, conns)
	kv := make([]pb.KVClient, conns)
	for i := 0; i < conns; i++ {
		ep := strings.TrimPrefix(strings.TrimPrefix(endpoints[i%len(endpoints)], "http://"), "https://")
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		conn, err := grpc.DialContext(
			ctx,
			ep,
			grpc.WithTransportCredentials(insecure.NewCredentials()),
			grpc.WithBlock(),
		)
		cancel()
		if err != nil {
			for j := 0; j < i; j++ {
				_ = cc[j].Close()
			}
			return nil, nil, fmt.Errorf("dial %s: %w", ep, err)
		}
		cc[i] = conn
		kv[i] = pb.NewKVClient(conn)
	}
	return cc, kv, nil
}

func doOp(ctx context.Context, cli pb.KVClient, op string, key, val []byte) error {
	switch op {
	case "put":
		_, err := cli.Put(ctx, &pb.PutRequest{Key: key, Value: val})
		return err
	case "range":
		_, err := cli.Range(ctx, &pb.RangeRequest{Key: key})
		return err
	case "txn-put":
		_, err := cli.Txn(ctx, &pb.TxnRequest{
			Compare: []*pb.Compare{{
				Result:      pb.Compare_GREATER,
				Target:      pb.Compare_MOD,
				Key:         key,
				TargetUnion: &pb.Compare_ModRevision{ModRevision: -1},
			}},
			Success: []*pb.RequestOp{{
				Request: &pb.RequestOp_RequestPut{
					RequestPut: &pb.PutRequest{Key: key, Value: val},
				},
			}},
		})
		return err
	default:
		return fmt.Errorf("unknown op %q", op)
	}
}

func preloadKeys(kvs []pb.KVClient, keySpace int, val []byte) error {
	var wg sync.WaitGroup
	errCh := make(chan error, 16)
	workers := 16
	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			cli := kvs[id%len(kvs)]
			for k := id; k < keySpace; k += workers {
				ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
				_, err := cli.Put(ctx, &pb.PutRequest{
					Key:   []byte(fmt.Sprintf("/bench/k/%06d", k)),
					Value: val,
				})
				cancel()
				if err != nil {
					select {
					case errCh <- err:
					default:
					}
					return
				}
			}
		}(w)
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

func main() {
	system := flag.String("system", "pelago", "system label")
	scenario := flag.String("scenario", "steady", "scenario label")
	endpointsFlag := flag.String("endpoints", "127.0.0.1:2379", "comma-separated host:port endpoints")
	mode := flag.String("mode", "steady", "steady or open")
	op := flag.String("op", "put", "put, range, txn-put, or mixed")
	readRatio := flag.Float64("read-ratio", 0.0, "fraction of range ops when op=mixed")
	conns := flag.Int("conns", 16, "gRPC TCP connections")
	clients := flag.Int("clients", 64, "concurrent closed-loop workers (steady mode)")
	rate := flag.Int("rate", 5000, "offered ops/s (open mode)")
	maxInFlight := flag.Int("max-in-flight", 4096, "max concurrent requests in open mode")
	keySpace := flag.Int("key-space", 1024, "number of distinct keys")
	valSize := flag.Int("val-size", 256, "value size in bytes")
	warmup := flag.Duration("warmup", 2*time.Second, "warmup duration")
	duration := flag.Duration("duration", 10*time.Second, "measurement duration")
	reqTimeout := flag.Duration("req-timeout", 5*time.Second, "per-request timeout")
	flag.Parse()

	endpoints := strings.Split(*endpointsFlag, ",")
	cc, kvs, err := dialPool(endpoints, *conns)
	if err != nil {
		fmt.Fprintf(os.Stderr, "dial error: %v\n", err)
		os.Exit(1)
	}
	defer func() {
		for _, c := range cc {
			_ = c.Close()
		}
	}()

	val := make([]byte, *valSize)
	for i := range val {
		val[i] = byte('a' + (i % 26))
	}
	keys := make([][]byte, *keySpace)
	for i := 0; i < *keySpace; i++ {
		keys[i] = []byte(fmt.Sprintf("/bench/k/%06d", i))
	}

	if *op == "range" || *op == "mixed" {
		if err := preloadKeys(kvs, *keySpace, val); err != nil {
			fmt.Fprintf(os.Stderr, "preload error: %v\n", err)
			os.Exit(1)
		}
	}

	var (
		latMu      sync.Mutex
		latencies  = make([]int64, 0, 200000)
		completed  atomic.Int64
		errCount   atomic.Int64
		unanswered atomic.Int64
	)

	var elapsed time.Duration

	if *mode == "steady" {
		measureStart := time.Now().Add(*warmup)
		stopAt := measureStart.Add(*duration)
		var wg sync.WaitGroup
		for w := 0; w < *clients; w++ {
			wg.Add(1)
			go func(id int) {
				defer wg.Done()
				rng := rand.New(rand.NewSource(int64(id + 1)))
				cli := kvs[id%len(kvs)]
				localLats := make([]int64, 0, 4096)
				for {
					now := time.Now()
					if !now.Before(stopAt) {
						break
					}
					k := keys[rng.Intn(*keySpace)]
					curOp := *op
					if curOp == "mixed" {
						if rng.Float64() < *readRatio {
							curOp = "range"
						} else {
							curOp = "put"
						}
					}
					t0 := time.Now()
					ctx, cancel := context.WithTimeout(context.Background(), *reqTimeout)
					err := doOp(ctx, cli, curOp, k, val)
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
		// Open-loop paced arrival scheduler measuring from scheduled dispatch timestamp.
		totalDur := *warmup + *duration
		totalReqs := int(float64(*rate) * totalDur.Seconds())
		intervalNs := 1e9 / float64(*rate)
		sem := make(chan struct{}, *maxInFlight)
		start := time.Now()
		measureStart := start.Add(*warmup)
		stopAt := measureStart.Add(*duration)

		var wg sync.WaitGroup
		rng := rand.New(rand.NewSource(42))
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
			k := keys[rng.Intn(*keySpace)]
			curOp := *op
			if curOp == "mixed" {
				if rng.Float64() < *readRatio {
					curOp = "range"
				} else {
					curOp = "put"
				}
			}

			wg.Add(1)
			go func(scheduled time.Time, record bool, c pb.KVClient, opName string, key []byte) {
				defer wg.Done()
				defer func() { <-sem }()
				ctx, cancel := context.WithTimeout(context.Background(), *reqTimeout)
				err := doOp(ctx, c, opName, key, val)
				cancel()
				latUs := time.Since(scheduled).Microseconds()
				if record {
					if err != nil {
						errCount.Add(1)
					} else {
						completed.Add(1)
						latMu.Lock()
						latencies = append(latencies, latUs)
						latMu.Unlock()
					}
				}
			}(sched, inWindow, cli, curOp, k)
		}
		wg.Wait()
		elapsed = *duration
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

	res := result{
		System:      *system,
		Scenario:    *scenario,
		Mode:        *mode,
		Op:          *op,
		OfferedRate: *rate,
		DurationSec: elapsed.Seconds(),
		Completed:   completed.Load(),
		Errors:      errCount.Load(),
		Unanswered:  unanswered.Load(),
		Throughput:  float64(completed.Load()) / elapsed.Seconds(),
		MeanUs:      math.Round(meanUs*10) / 10,
		P50Us:       percentile(latencies, 50),
		P95Us:       percentile(latencies, 95),
		P99Us:       percentile(latencies, 99),
		P999Us:      percentile(latencies, 99.9),
		MaxUs:       maxUs,
	}
	if *mode == "steady" {
		res.OfferedRate = 0
	}
	enc, _ := json.Marshal(res)
	fmt.Println(string(enc))
}
