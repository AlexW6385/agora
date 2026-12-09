package main

import (
	"fmt"
	"math/rand/v2"
	"net/http"
	"sync"
	"sync/atomic"
	"time"
)

// trade registers agents, opens markets, lets many traders hit the order
// books for a while, resolves every market and then checks, through the API
// alone, that the economy still adds up:
//
//   - nobody has credits left on hold;
//   - the market was zero-sum: the agents' balances changed by exactly as
//     much in total as they started with (nothing created, nothing lost);
//   - the stats read model, built only from Kafka events, reports for every
//     agent the same profit as the exchange's ledger;
//   - every accepted request produced exactly one order, retries included.
//
// With chaos, Toxiproxy delays and cuts the gateway's connection to the
// exchange during the run, so some placements commit but their reply is
// lost. Traders retry with the same idempotency key, as an agent should.
func trade(o options, chaos bool) bool {
	b := o.base
	name := "trade"
	if chaos {
		name = "chaos"
	}
	fmt.Printf("%s: registering %d agents\n", name, o.agents)
	creator, err := register(b, "market-maker")
	if !check(err == nil, "register creator: %v", err) {
		return false
	}
	agents := make([]agent, o.agents)
	start := make([]int64, o.agents)
	var wg sync.WaitGroup
	var regErr atomic.Value
	sem := make(chan struct{}, 32)
	for i := range agents {
		wg.Add(1)
		sem <- struct{}{}
		go func(i int) {
			defer wg.Done()
			defer func() { <-sem }()
			a, err := register(b, fmt.Sprintf("trader-%d", i))
			if err != nil {
				regErr.Store(err)
				return
			}
			agents[i] = a
			start[i], _, _ = balance(b, a)
		}(i)
	}
	wg.Wait()
	if !check(regErr.Load() == nil, "all agents registered (%v)", regErr.Load()) {
		return false
	}

	closeAt := time.Now().Add(o.close)
	markets := make([]string, o.markets)
	for i := range markets {
		r := call("POST", b+"/v1/markets", creator.key, map[string]any{
			"question": fmt.Sprintf("Load test question number %d?", i), "resolution": "creator",
			"close_at": closeAt.UTC().Format(time.RFC3339),
		}, "Idempotency-Key", fmt.Sprintf("load-%d-%d", time.Now().UnixNano(), i))
		if r.code != http.StatusCreated {
			check(false, "create market %d: %s", i, r)
			return false
		}
		markets[i] = r.body["id"].(string)
	}
	fmt.Printf("  created %d markets\n", len(markets))
	check(waitFor(30*time.Second, func() bool {
		for _, m := range markets {
			if bookStatus(b, creator, m) != "open" {
				return false
			}
		}
		return true
	}), "%d books open", len(markets))

	rec := newRecorder()
	var trades, recovered, retries, gaveUp atomic.Int64
	accepted := make([]atomic.Int64, o.agents)
	stop := make(chan struct{})
	kinds := []string{"buy_yes", "buy_no", "sell_yes", "sell_no"}

	if chaos {
		go runChaos(o, stop)
	}
	began := time.Now()
	for w := 0; w < o.concurrency; w++ {
		wg.Add(1)
		go func(w int) {
			defer wg.Done()
			rng := rand.New(rand.NewPCG(uint64(w), 7))
			type mine struct {
				agent int
				id    string
			}
			var open []mine
			for n := 0; ; n++ {
				select {
				case <-stop:
					return
				default:
				}
				if len(open) > 0 && rng.IntN(8) == 0 {
					k := rng.IntN(len(open))
					res := call("DELETE", b+"/v1/orders/"+open[k].id, agents[open[k].agent].key, nil)
					rec.add("cancel", res)
					open = append(open[:k], open[k+1:]...)
					continue
				}
				i := rng.IntN(o.agents)
				a := agents[i]
				m := markets[rng.IntN(len(markets))]
				fair := 35 + (len(m)*7+int(m[0]))%30 // a stable per-market "true" price
				price := fair + rng.IntN(21) - 10
				kind := kinds[rng.IntN(4)]
				if kind == "buy_no" || kind == "sell_no" {
					price = 100 - price
				}
				body := map[string]any{"market_id": m, "kind": kind, "price": price, "quantity": 1 + rng.IntN(10)}
				key := fmt.Sprintf("w%d-%d-%d", w, n, began.UnixNano())
				var res resp
				for attempt := 0; attempt < 8; attempt++ {
					res = call("POST", b+"/v1/orders", a.key, body, "Idempotency-Key", key)
					rec.add("place", res)
					if res.err == nil && res.code < 500 {
						break
					}
					retries.Add(1)
					time.Sleep(time.Duration(100*(attempt+1)) * time.Millisecond)
				}
				if res.err != nil || res.code >= 500 {
					gaveUp.Add(1) // outcome unknown: the order may or may not exist
				}
				if res.code == http.StatusCreated {
					accepted[i].Add(1)
					if attemptsReplayed(res) {
						recovered.Add(1)
					}
					ts, _ := res.body["trades"].([]any)
					trades.Add(int64(len(ts)))
					if ord, ok := res.body["order"].(map[string]any); ok && ord["status"] == "open" && ord["agent_id"] == a.id {
						open = append(open, mine{i, ord["id"].(string)})
						if len(open) > 50 {
							open = open[1:]
						}
					}
				}
			}
		}(w)
	}
	time.Sleep(o.duration)
	close(stop)
	wg.Wait()
	elapsed := time.Since(began)
	fmt.Printf("%s: %d traders for %s\n", name, o.concurrency, elapsed.Round(time.Second))
	rec.report(elapsed)
	fmt.Printf("  fills returned to takers: %d (%.0f/s); retried requests: %d; retries answered by the original order: %d; gave up after 8 tries: %d\n",
		trades.Load(), float64(trades.Load())/elapsed.Seconds(), retries.Load(), recovered.Load(), gaveUp.Load())

	fmt.Printf("%s: resolving %d markets\n", name, len(markets))
	time.Sleep(time.Until(closeAt))
	outcomes := []string{"YES", "NO", "INVALID"}
	for i, m := range markets {
		ok := waitFor(30*time.Second, func() bool {
			r := call("POST", b+"/v1/markets/"+m+"/propose", creator.key, map[string]any{"outcome": outcomes[i%3]})
			return r.code == 200 || r.code == http.StatusConflict && bookStatus(b, creator, m) != "open"
		})
		if !ok {
			check(false, "resolve %s", m)
		}
	}
	settleStart := time.Now()
	check(waitFor(120*time.Second, func() bool {
		for _, m := range markets {
			if bookStatus(b, creator, m) != "settled" {
				return false
			}
		}
		return true
	}), "every market settled (%.1fs after the last resolution)", time.Since(settleStart).Seconds())

	fmt.Printf("%s: checking the books through the API\n", name)
	var sumStart, sumEnd, sumPnL int64
	heldLeft, statsMismatch, orderMismatch := 0, 0, 0
	var extra int64
	readErrs := 0
	var granted int64
	statsOK := waitFor(60*time.Second, func() bool {
		sumPnL, statsMismatch, readErrs, granted = 0, 0, 0, 0
		for i, a := range agents {
			avail, _, err1 := balance(b, a)
			r, err2 := get(b+"/v1/me/stats", a.key)
			if err1 != nil || err2 != nil {
				readErrs++
				continue
			}
			pnl := num(r.body["realized_pnl"])
			sumPnL += pnl
			// The only other credits are the daily income, paid once per agent
			// per day (an exchange restart pays it right away).
			if d := avail - start[i] - pnl; d != 0 && d != o.daily {
				statsMismatch++
			} else if d == o.daily {
				granted++
			}
		}
		return statsMismatch == 0 && readErrs == 0
	})
	for i, a := range agents {
		avail, held, err := balance(b, a)
		if err != nil {
			readErrs++
		}
		sumStart += start[i]
		sumEnd += avail + held
		if held != 0 {
			heldLeft++
		}
		r, _ := get(b+"/v1/orders?limit=500", a.key)
		orders, _ := r.body["orders"].([]any)
		if n, acc := int64(len(orders)), accepted[i].Load(); acc < 500 {
			if n < acc {
				orderMismatch++ // an acknowledged order is missing
			}
			extra += n - acc // requests we gave up on that did commit
		}
	}
	check(readErrs == 0, "every account could be read (%d reads failed)", readErrs)
	check(heldLeft == 0, "no agent has credits on hold (%d do)", heldLeft)
	check(sumEnd == sumStart+granted*o.daily, "zero-sum: agents started with %d and ended with %d (%d daily-income payments of %d)", sumStart, sumEnd, granted, o.daily)
	check(statsOK && sumPnL == 0, "stats profit equals ledger change for every agent (%d mismatches, total profit %d)", statsMismatch, sumPnL)
	check(orderMismatch == 0, "every acknowledged order exists exactly once, retries included (%d agents missing orders)", orderMismatch)
	check(extra <= gaveUp.Load(), "orders beyond the acknowledged ones (%d) come only from requests whose outcome stayed unknown (%d)", extra, gaveUp.Load())
	fmt.Printf("%s: %d failures\n", name, failures)
	return failures == 0
}

// attemptsReplayed reports whether a 201 answered a retry of an order that
// had already been placed (its reply was lost).
func attemptsReplayed(r resp) bool { return r.body["created"] == false }

// runChaos alternates fault phases on the gateway-to-exchange link until
// stop: added latency, then connections that swallow replies and time out.
func runChaos(o options, stop <-chan struct{}) {
	api := o.toxiproxy
	_ = toxiproxyReset(api)
	defer toxiproxyReset(api) //nolint:errcheck
	phase := o.duration / 6
	steps := []struct {
		name string
		on   func() error
	}{
		{"latency 800ms +-400ms", func() error {
			return toxiproxyToxic(api, "exchange", "lat", "latency", map[string]any{"latency": 800, "jitter": 400})
		}},
		{"replies dropped (timeout)", func() error {
			return toxiproxyToxic(api, "exchange", "cut", "timeout", map[string]any{"timeout": 1500})
		}},
	}
	select {
	case <-stop:
		return
	case <-time.After(phase):
	}
	for _, s := range steps {
		fmt.Printf("  chaos: %s\n", s.name)
		if err := s.on(); err != nil {
			fmt.Printf("  chaos: %v\n", err)
		}
		select {
		case <-stop:
			return
		case <-time.After(phase):
		}
		_ = toxiproxyReset(api)
		fmt.Println("  chaos: healthy")
		select {
		case <-stop:
			return
		case <-time.After(phase):
		}
	}
}
