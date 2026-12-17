// loadtest — нагрузочный тест и демонстрация отсутствия двойной продажи.
//
//	go run ./cmd/loadtest -mode race -event 1 -seat B-7 -n 300
//	  300 пользователей одновременно бронируют ОДНО место → ровно 1 успех.
//
//	go run ./cmd/loadtest -mode throughput -event 2 -n 1000 -c 50
//	  1000 броней случайных мест, 50 параллельно → RPS и перцентили латентности.
package main

import (
	"bytes"
	"encoding/json"
	"flag"
	"fmt"
	"math/rand/v2"
	"net/http"
	"sort"
	"sync"
	"time"
)

func main() {
	url := flag.String("url", "http://localhost:8080", "gateway URL")
	mode := flag.String("mode", "race", "race | throughput")
	event := flag.Int64("event", 1, "event id")
	seat := flag.String("seat", "A-1", "seat for race mode")
	n := flag.Int("n", 200, "number of requests")
	c := flag.Int("c", 50, "concurrency")
	flag.Parse()

	client := &http.Client{Timeout: 15 * time.Second, Transport: &http.Transport{MaxIdleConnsPerHost: 200}}

	type result struct {
		code     int
		dur      time.Duration
		instance string
	}
	results := make([]result, *n)
	sem := make(chan struct{}, *c)
	start := make(chan struct{})
	var wg sync.WaitGroup

	for i := 0; i < *n; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			var seats []string
			if *mode == "race" {
				seats = []string{*seat}
			} else {
				seats = []string{fmt.Sprintf("%c-%d", 'A'+rand.IntN(10), 1+rand.IntN(20))}
			}
			body, _ := json.Marshal(map[string]any{
				"event_id": *event, "user_id": fmt.Sprintf("user-%d", i), "seats": seats,
			})
			<-start // все горутины стартуют одновременно
			sem <- struct{}{}
			defer func() { <-sem }()
			t0 := time.Now()
			req, _ := http.NewRequest("POST", *url+"/bookings", bytes.NewReader(body))
			req.Header.Set("Content-Type", "application/json")
			req.Header.Set("Idempotency-Key", fmt.Sprintf("lt-%d-%d", time.Now().UnixNano(), i))
			resp, err := client.Do(req)
			r := result{dur: time.Since(t0)}
			if err != nil {
				r.code = -1
			} else {
				r.code = resp.StatusCode
				r.instance = resp.Header.Get("X-Instance")
				resp.Body.Close()
			}
			results[i] = r
		}(i)
	}

	t0 := time.Now()
	close(start)
	wg.Wait()
	total := time.Since(t0)

	codes := map[int]int{}
	instances := map[string]int{}
	durs := make([]time.Duration, 0, *n)
	for _, r := range results {
		codes[r.code]++
		if r.instance != "" {
			instances[r.instance]++
		}
		durs = append(durs, r.dur)
	}
	sort.Slice(durs, func(a, b int) bool { return durs[a] < durs[b] })
	pct := func(p float64) time.Duration { return durs[int(float64(len(durs)-1)*p)] }

	fmt.Printf("mode=%s requests=%d concurrency=%d total=%s rps=%.1f\n",
		*mode, *n, *c, total.Round(time.Millisecond), float64(*n)/total.Seconds())
	fmt.Printf("status codes: %v   (202=booked, 409=seat taken, -1=network error)\n", codes)
	fmt.Printf("served by instances: %v\n", instances)
	fmt.Printf("latency p50=%s p95=%s p99=%s max=%s\n", pct(0.50), pct(0.95), pct(0.99), durs[len(durs)-1])
	if *mode == "race" {
		if codes[202] == 1 {
			fmt.Println("✅ OK: место продано ровно одному пользователю, двойной продажи нет")
		} else {
			fmt.Printf("⚠️  успешных броней: %d (ожидалось 1; если 0 — место уже было занято до теста)\n", codes[202])
		}
	}
}
