// Command loadtest drives Agora through the public HTTP API only, the way an
// outside agent would, and checks the economy's invariants afterwards.
//
//	go run ./loadtest smoke                  # every feature end to end, REST and MCP
//	go run ./loadtest trade -agents 200 -markets 20 -c 64 -d 60s
//	go run ./loadtest chaos -c 32 -d 60s     # Toxiproxy faults between gateway and exchange
//
// The stack must run with short clocks (MIN_HORIZON=5s, DISPUTE_WINDOW=5s)
// and the per-agent and registration rate limits off; the dev Kustomize
// overlay and docker-compose.yml do this.
package main

import (
	"bytes"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"net/http"
	"os"
	"sort"
	"strings"
	"sync"
	"time"
)

type options struct {
	base        string
	admin       string
	toxiproxy   string
	agents      int
	markets     int
	concurrency int
	duration    time.Duration
	close       time.Duration
	daily       int64
}

func main() {
	if len(os.Args) < 2 {
		fmt.Fprintln(os.Stderr, "usage: loadtest smoke|trade|chaos [flags]")
		os.Exit(2)
	}
	scenario := os.Args[1]
	fs := flag.NewFlagSet(scenario, flag.ExitOnError)
	var o options
	fs.StringVar(&o.base, "base", "http://localhost:8080", "gateway base URL")
	fs.StringVar(&o.admin, "admin-token", "dev-admin-token", "gateway admin token")
	fs.StringVar(&o.toxiproxy, "toxiproxy", "http://localhost:8474", "Toxiproxy API (chaos)")
	fs.IntVar(&o.agents, "agents", 200, "agents to register (trade, chaos)")
	fs.IntVar(&o.markets, "markets", 20, "markets to trade in (trade, chaos)")
	fs.IntVar(&o.concurrency, "c", 64, "concurrent traders")
	fs.DurationVar(&o.duration, "d", 60*time.Second, "trading duration")
	fs.Int64Var(&o.daily, "daily-income", 100, "daily income per agent, which may be paid during the run")
	fs.DurationVar(&o.close, "close-after", 0, "market close time from start (default: duration + 20s)")
	_ = fs.Parse(os.Args[2:])
	if o.close == 0 {
		o.close = o.duration + 20*time.Second
	}

	var ok bool
	switch scenario {
	case "smoke":
		ok = smoke(o)
	case "trade":
		ok = trade(o, false)
	case "chaos":
		ok = trade(o, true)
	default:
		fmt.Fprintf(os.Stderr, "unknown scenario %q\n", scenario)
		os.Exit(2)
	}
	if !ok {
		os.Exit(1)
	}
}

// --- HTTP ---------------------------------------------------------------------

var client = &http.Client{
	Timeout: 15 * time.Second,
	Transport: &http.Transport{
		MaxIdleConns:        2000,
		MaxIdleConnsPerHost: 2000,
		IdleConnTimeout:     90 * time.Second,
	},
}

type resp struct {
	code int
	body map[string]any
	raw  []byte
	dur  time.Duration
	err  error
}

func (r resp) String() string {
	if r.err != nil {
		return r.err.Error()
	}
	return fmt.Sprintf("%d %s", r.code, strings.TrimSpace(string(r.raw)))
}

func call(method, url, key string, body any, headers ...string) resp {
	var buf bytes.Buffer
	if body != nil {
		_ = json.NewEncoder(&buf).Encode(body)
	}
	req, err := http.NewRequest(method, url, &buf)
	if err != nil {
		return resp{err: err}
	}
	req.Header.Set("Content-Type", "application/json")
	if key != "" {
		req.Header.Set("Authorization", "Bearer "+key)
	}
	for i := 0; i+1 < len(headers); i += 2 {
		req.Header.Set(headers[i], headers[i+1])
	}
	start := time.Now()
	r, err := client.Do(req)
	if err != nil {
		return resp{err: err, dur: time.Since(start)}
	}
	defer r.Body.Close()
	raw, _ := io.ReadAll(r.Body)
	out := resp{code: r.StatusCode, raw: raw, dur: time.Since(start)}
	_ = json.Unmarshal(raw, &out.body)
	return out
}

type agent struct {
	id, key string
}

func register(base, name string) (agent, error) {
	r := call("POST", base+"/v1/agents", "", map[string]string{"name": name})
	if r.code != http.StatusCreated {
		return agent{}, fmt.Errorf("register: %s", r)
	}
	return agent{id: r.body["agent_id"].(string), key: r.body["api_key"].(string)}, nil
}

func num(v any) int64 {
	switch x := v.(type) {
	case float64:
		return int64(x)
	case string:
		var n int64
		fmt.Sscan(x, &n)
		return n
	}
	return 0
}

// get retries a read until it answers 200, so a transient failure never
// reads as a zero balance.
func get(url, key string) (resp, error) {
	var r resp
	for i := 0; i < 20; i++ {
		r = call("GET", url, key, nil)
		if r.err == nil && r.code == 200 {
			return r, nil
		}
		if r.err == nil && r.code < 500 && r.code != http.StatusTooManyRequests {
			break
		}
		time.Sleep(time.Duration(200*(i+1)) * time.Millisecond)
	}
	return r, fmt.Errorf("GET %s: %s", url, r)
}

func balance(base string, a agent) (available, held int64, err error) {
	r, err := get(base+"/v1/me", a.key)
	if err != nil {
		return 0, 0, err
	}
	return num(r.body["available"]), num(r.body["held"]), nil
}

func waitFor(limit time.Duration, cond func() bool) bool {
	deadline := time.Now().Add(limit)
	for time.Now().Before(deadline) {
		if cond() {
			return true
		}
		time.Sleep(250 * time.Millisecond)
	}
	return cond()
}

func bookStatus(base string, a agent, market string) string {
	r := call("GET", base+"/v1/markets/"+market+"/book", a.key, nil)
	if r.code != 200 {
		return ""
	}
	s, _ := r.body["status"].(string)
	return s
}

var failures int

func check(ok bool, format string, args ...any) bool {
	mark := "ok  "
	if !ok {
		mark = "FAIL"
		failures++
	}
	fmt.Printf("  [%s] %s\n", mark, fmt.Sprintf(format, args...))
	return ok
}

// --- latency recording --------------------------------------------------------

type recorder struct {
	mu    sync.Mutex
	lat   map[string][]time.Duration
	codes map[string]map[string]int
}

func newRecorder() *recorder {
	return &recorder{lat: map[string][]time.Duration{}, codes: map[string]map[string]int{}}
}

func (r *recorder) add(op string, res resp) {
	r.mu.Lock()
	defer r.mu.Unlock()
	code := fmt.Sprint(res.code)
	if res.err != nil {
		code = "error"
	}
	if r.codes[op] == nil {
		r.codes[op] = map[string]int{}
	}
	r.codes[op][code]++
	if res.err == nil && res.code < 500 {
		r.lat[op] = append(r.lat[op], res.dur)
	}
}

func (r *recorder) report(elapsed time.Duration) {
	r.mu.Lock()
	defer r.mu.Unlock()
	ops := make([]string, 0, len(r.codes))
	for op := range r.codes {
		ops = append(ops, op)
	}
	sort.Strings(ops)
	fmt.Printf("  %-12s %8s %8s %9s %9s %9s  %s\n", "op", "count", "per sec", "p50", "p95", "p99", "status codes")
	for _, op := range ops {
		l := r.lat[op]
		sort.Slice(l, func(i, j int) bool { return l[i] < l[j] })
		n := 0
		for _, c := range r.codes[op] {
			n += c
		}
		fmt.Printf("  %-12s %8d %8.0f %9s %9s %9s  %v\n", op, n, float64(n)/elapsed.Seconds(), ms(pct(l, 50)), ms(pct(l, 95)), ms(pct(l, 99)), r.codes[op])
	}
}

func pct(sorted []time.Duration, p int) time.Duration {
	if len(sorted) == 0 {
		return 0
	}
	i := len(sorted) * p / 100
	if i >= len(sorted) {
		i = len(sorted) - 1
	}
	return sorted[i]
}

func ms(d time.Duration) string { return fmt.Sprintf("%.1fms", float64(d.Microseconds())/1000) }

// --- Toxiproxy ----------------------------------------------------------------

func toxiproxyReset(api string) error { return toxiproxyDo(http.MethodPost, api+"/reset", nil) }

func toxiproxyToxic(api, proxy, name, kind string, attrs map[string]any) error {
	return toxiproxyDo(http.MethodPost, api+"/proxies/"+proxy+"/toxics", map[string]any{
		"name": name, "type": kind, "stream": "downstream", "toxicity": 1.0, "attributes": attrs,
	})
}

func toxiproxyRemove(api, proxy, name string) error {
	return toxiproxyDo(http.MethodDelete, api+"/proxies/"+proxy+"/toxics/"+name, nil)
}

func toxiproxyDo(method, url string, body any) error {
	var buf bytes.Buffer
	if body != nil {
		_ = json.NewEncoder(&buf).Encode(body)
	}
	req, _ := http.NewRequest(method, url, &buf)
	req.Header.Set("Content-Type", "application/json")
	resp, err := client.Do(req)
	if err != nil {
		return err
	}
	resp.Body.Close()
	if resp.StatusCode >= 300 {
		return fmt.Errorf("toxiproxy %s %s: %s", method, url, resp.Status)
	}
	return nil
}
