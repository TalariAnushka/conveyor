// Command loadgen floods the API with jobs and measures throughput.
//
//	go run ./cmd/loadgen -n 10000 -c 50 -type sleep -payload '{"ms":10}'
package main

import (
	"bytes"
	"encoding/json"
	"flag"
	"fmt"
	"net/http"
	"os"
	"sort"
	"sync"
	"sync/atomic"
	"time"
)

func main() {
	url := flag.String("url", "http://localhost:8080", "API base URL")
	n := flag.Int("n", 1000, "jobs to enqueue")
	c := flag.Int("c", 32, "concurrent HTTP clients")
	typ := flag.String("type", "echo", "job type")
	queue := flag.String("queue", "default", "queue name")
	payload := flag.String("payload", `{"hello":"world"}`, "JSON payload")
	wait := flag.Bool("wait", true, "wait until the queue drains")
	token := flag.String("token", "", "admin token, if the API requires one")
	flag.Parse()

	body, _ := json.Marshal(map[string]any{"queue": *queue, "type": *typ, "payload": json.RawMessage(*payload)})
	client := &http.Client{Timeout: 10 * time.Second, Transport: &http.Transport{MaxIdleConnsPerHost: *c}}

	var next, failed atomic.Int64
	lat := make([]time.Duration, *n)
	start := time.Now()
	var wg sync.WaitGroup
	for i := 0; i < *c; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for {
				k := next.Add(1) - 1
				if k >= int64(*n) {
					return
				}
				t := time.Now()
				req, _ := http.NewRequest(http.MethodPost, *url+"/v1/jobs", bytes.NewReader(body))
				req.Header.Set("Content-Type", "application/json")
				if *token != "" {
					req.Header.Set("Authorization", "Bearer "+*token)
				}
				resp, err := client.Do(req)
				lat[k] = time.Since(t)
				if err != nil || resp.StatusCode != http.StatusAccepted {
					failed.Add(1)
				}
				if resp != nil {
					resp.Body.Close()
				}
			}
		}()
	}
	wg.Wait()
	enq := time.Since(start)
	sort.Slice(lat, func(i, j int) bool { return lat[i] < lat[j] })
	pct := func(p float64) time.Duration { return lat[int(float64(len(lat)-1)*p)] }
	fmt.Printf("enqueued %d jobs in %v (%.0f jobs/s), failed=%d\n", *n, enq.Round(time.Millisecond), float64(*n)/enq.Seconds(), failed.Load())
	fmt.Printf("enqueue latency p50=%v p95=%v p99=%v\n", pct(.5), pct(.95), pct(.99))
	if !*wait {
		return
	}
	for {
		resp, err := client.Get(*url + "/v1/queues")
		if err != nil {
			fmt.Fprintln(os.Stderr, err)
			os.Exit(1)
		}
		var st struct {
			Queues []struct {
				Queue                          string
				Ready, Delayed, Inflight, Dead int64
			}
		}
		json.NewDecoder(resp.Body).Decode(&st)
		resp.Body.Close()
		var pending, dead int64
		for _, q := range st.Queues {
			if q.Queue == *queue {
				pending, dead = q.Ready+q.Delayed+q.Inflight, q.Dead
			}
		}
		if pending == 0 {
			total := time.Since(start)
			fmt.Printf("drained in %v end-to-end (%.0f jobs/s), dead=%d\n", total.Round(time.Millisecond), float64(*n)/total.Seconds(), dead)
			return
		}
		time.Sleep(200 * time.Millisecond)
	}
}
