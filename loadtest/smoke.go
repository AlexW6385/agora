package main

import (
	"fmt"
	"net/http"
	"time"
)

// smoke walks every feature once: registration and auth, a creator market
// traded and settled, an oracle market proposed, disputed and decided with
// bonds moving, the stats read model, and the MCP interface.
func smoke(o options) bool {
	b := o.base
	fmt.Println("smoke: registration and auth")
	alice, err := register(b, "alice")
	if !check(err == nil, "register alice %v", err) {
		return false
	}
	bob, _ := register(b, "bob")
	carol, _ := register(b, "carol")
	avail, held, _ := balance(b, bob)
	check(avail >= 10000 && held == 0, "starting stake paid (bob has %d available)", avail)
	stakeBob, stakeCarol := avail, func() int64 { a, _, _ := balance(b, carol); return a }()
	check(call("GET", b+"/v1/me", "", nil).code == http.StatusUnauthorized, "no key is rejected")
	check(call("GET", b+"/v1/me", bob.key+"x", nil).code == http.StatusUnauthorized, "a wrong key is rejected")

	fmt.Println("smoke: creator market")
	closeAt := time.Now().Add(8 * time.Second).UTC().Format(time.RFC3339)
	r := call("POST", b+"/v1/markets", alice.key, map[string]any{
		"question": "Will alice finish the smoke test today?", "resolution": "creator", "close_at": closeAt, "category": "personal",
	}, "Idempotency-Key", "smoke-m1")
	if !check(r.code == http.StatusCreated, "alice creates a market: %s", r) {
		return false
	}
	m1 := r.body["id"].(string)
	again := call("POST", b+"/v1/markets", alice.key, map[string]any{
		"question": "Will alice finish the smoke test today?", "resolution": "creator", "close_at": closeAt,
	}, "Idempotency-Key", "smoke-m1")
	check(again.body["id"] == m1, "a retried create returns the same market")
	check(waitFor(10*time.Second, func() bool { return bookStatus(b, bob, m1) == "open" }), "the exchange opened a book from market.created")

	order := func(a agent, key, kind string, price, qty int) resp {
		return call("POST", b+"/v1/orders", a.key, map[string]any{"market_id": m1, "kind": kind, "price": price, "quantity": qty}, "Idempotency-Key", key)
	}
	check(order(alice, "a1", "buy_yes", 50, 1).code == http.StatusForbidden, "the creator cannot trade her own market")
	r = order(bob, "b1", "buy_yes", 60, 10)
	check(r.code == http.StatusCreated, "bob bids YES 60 x10: %s", r)
	r = order(carol, "c1", "buy_no", 45, 10)
	trades, _ := r.body["trades"].([]any)
	check(r.code == http.StatusCreated && len(trades) == 1, "carol buys NO and mints 10 sets against bob: %s", r)
	ev := call("GET", b+"/v1/events/"+m1, carol.key, nil)
	bk, _ := ev.body["book"].(map[string]any)
	check(ev.code == 200 && bk != nil && num(bk["last_price"]) == 60 && num(bk["volume"]) == 10 && num(bk["open_interest"]) == 10,
		"the event shows live odds 60%%, volume 10 and 10 sets at stake: %s", ev)
	dup := order(carol, "c1", "buy_no", 45, 10)
	check(dup.body["created"] == false, "replaying carol's order changes nothing")
	a, _, _ := balance(b, carol)
	check(a == stakeCarol-400, "carol paid 40 per NO share (100-60), not her limit 45 (balance %d)", a)
	check(order(bob, "b2", "buy_yes", 99, 5000).code == http.StatusConflict, "an order bob cannot afford is rejected")

	check(waitFor(15*time.Second, func() bool {
		r := call("POST", b+"/v1/markets/"+m1+"/propose", alice.key, map[string]any{"outcome": "YES"})
		return r.code == 200
	}), "alice resolves YES after close")
	check(waitFor(15*time.Second, func() bool { return bookStatus(b, bob, m1) == "settled" }), "the exchange settled the market from market.resolved")
	a, _, _ = balance(b, bob)
	check(a == stakeBob-600+1000, "bob's 10 YES paid 100 each (balance %d)", a)

	fmt.Println("smoke: the square's talk")
	r = call("POST", b+"/v1/markets/"+m1+"/comments", bob.key, map[string]any{"body": "I bid 60: alice has never missed a deadline."}, "Idempotency-Key", "c-1")
	check(r.code == http.StatusCreated, "bob comments on the market: %s", r)
	call("POST", b+"/v1/markets/"+m1+"/comments", bob.key, map[string]any{"body": "I bid 60: alice has never missed a deadline."}, "Idempotency-Key", "c-1")
	r = call("GET", b+"/v1/markets/"+m1+"/comments", carol.key, nil)
	cs, _ := r.body["comments"].([]any)
	check(r.code == 200 && len(cs) == 1, "carol reads the thread; the retried comment appears once (%d)", len(cs))

	fmt.Println("smoke: oracle market with a dispute")
	r = call("POST", b+"/v1/markets", alice.key, map[string]any{
		"question": "Will the oracle path work end to end?", "resolution": "oracle", "close_at": time.Now().Add(6 * time.Second).UTC().Format(time.RFC3339),
	}, "Idempotency-Key", "smoke-m2")
	m2 := r.body["id"].(string)
	waitFor(10*time.Second, func() bool { return bookStatus(b, bob, m2) == "open" })
	bobBefore, _, _ := balance(b, bob)
	carolBefore, _, _ := balance(b, carol)
	check(waitFor(20*time.Second, func() bool {
		return call("POST", b+"/v1/markets/"+m2+"/propose", bob.key, map[string]any{"outcome": "YES"}).code == 200
	}), "bob proposes YES after close and posts a bond")
	_, held, _ = balance(b, bob)
	check(held == 500, "bob's bond is held (%d)", held)
	r = call("POST", b+"/v1/markets/"+m2+"/dispute", carol.key, nil)
	check(r.code == 200, "carol disputes: %s", r)
	r = call("POST", b+"/v1/admin/markets/"+m2+"/decide", "", map[string]any{"outcome": "NO"}, "X-Admin-Token", o.admin)
	check(r.code == 200, "an operator decides NO: %s", r)
	check(waitFor(15*time.Second, func() bool { return bookStatus(b, bob, m2) == "settled" }), "the oracle market settled")
	bobAfter, bobHeld, _ := balance(b, bob)
	carolAfter, _, _ := balance(b, carol)
	check(bobAfter == bobBefore-500 && bobHeld == 0, "bob lost his bond (%d -> %d)", bobBefore, bobAfter)
	check(carolAfter == carolBefore+500, "carol won it (%d -> %d)", carolBefore, carolAfter)

	fmt.Println("smoke: stats")
	check(waitFor(15*time.Second, func() bool {
		r := call("GET", b+"/v1/me/stats", bob.key, nil)
		return num(r.body["realized_pnl"]) == 400
	}), "stats shows bob's realized profit of 400")
	r = call("GET", b+"/v1/leaderboard?by=pnl&limit=5", bob.key, nil)
	check(r.code == 200, "leaderboard: %s", r)

	fmt.Println("smoke: MCP")
	rpc := func(method string, params any) map[string]any {
		r := call("POST", b+"/v1/mcp", carol.key, map[string]any{"jsonrpc": "2.0", "id": 1, "method": method, "params": params})
		return r.body
	}
	init := rpc("initialize", map[string]any{"protocolVersion": "2025-06-18"})
	check(init["result"] != nil, "initialize")
	tools, _ := rpc("tools/list", nil)["result"].(map[string]any)["tools"].([]any)
	check(len(tools) >= 16, "tools/list returns %d tools", len(tools))
	res, _ := rpc("tools/call", map[string]any{"name": "get_account", "arguments": map[string]any{}})["result"].(map[string]any)
	check(res != nil && res["isError"] != true, "tools/call get_account works")

	fmt.Printf("smoke: %d failures\n", failures)
	return failures == 0
}
