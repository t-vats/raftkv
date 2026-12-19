// Command raftkv-bench is a closed-loop load generator for a raftkv cluster.
package main

import (
	"flag"
	"fmt"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/YOUR_GITHUB_USERNAME/raftkv/kv/client"
)

func main() {
	addrs := flag.String("addrs", "127.0.0.1:8001,127.0.0.1:8002,127.0.0.1:8003", "HTTP endpoints")
	conc := flag.Int("c", 16, "concurrent clients")
	dur := flag.Duration("d", 10*time.Second, "duration")
	readPct := flag.Int("reads", 50, "percent of operations that are reads")
	size := flag.Int("size", 128, "value size in bytes")
	flag.Parse()

	val := strings.Repeat("x", *size)
	var (
		mu   sync.Mutex
		lats []time.Duration
		errs int
		wg   sync.WaitGroup
	)
	end := time.Now().Add(*dur)
	start := time.Now()
	for w := 0; w < *conc; w++ {
		wg.Add(1)
		go func(w int) {
			defer wg.Done()
			cl := client.New(strings.Split(*addrs, ",")...)
			var local []time.Duration
			e := 0
			for i := 0; time.Now().Before(end); i++ {
				key := fmt.Sprintf("bench/%d/%d", w, i%64)
				t0 := time.Now()
				var err error
				if i%100 < *readPct {
					_, err = cl.Get(key)
					if err == client.ErrNotFound {
						err = nil
					}
				} else {
					err = cl.Put(key, val)
				}
				if err != nil {
					e++
					continue
				}
				local = append(local, time.Since(t0))
			}
			mu.Lock()
			lats = append(lats, local...)
			errs += e
			mu.Unlock()
		}(w)
	}
	wg.Wait()
	el := time.Since(start)
	sort.Slice(lats, func(i, j int) bool { return lats[i] < lats[j] })
	p := func(q float64) time.Duration {
		if len(lats) == 0 {
			return 0
		}
		return lats[int(float64(len(lats)-1)*q)]
	}
	fmt.Printf("clients=%d duration=%s reads=%d%% value=%dB\n", *conc, el.Round(time.Millisecond), *readPct, *size)
	fmt.Printf("ops=%d errors=%d throughput=%.0f ops/s\n", len(lats), errs, float64(len(lats))/el.Seconds())
	fmt.Printf("latency p50=%s p95=%s p99=%s max=%s\n", p(.5), p(.95), p(.99), p(1))
}
