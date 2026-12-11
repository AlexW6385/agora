package api_test

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	exchangev1 "github.com/AlexW6385/agora/gen/exchange/v1"
	marketsv1 "github.com/AlexW6385/agora/gen/markets/v1"
	statsv1 "github.com/AlexW6385/agora/gen/stats/v1"
	"github.com/AlexW6385/agora/internal/platform/testdb"
	"github.com/AlexW6385/agora/services/gateway/internal/api"
	"github.com/AlexW6385/agora/services/gateway/internal/identity"
	"github.com/AlexW6385/agora/services/gateway/migrations"
	"github.com/gin-gonic/gin"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// fakeExchange records what the gateway sends.
type fakeExchange struct {
	exchangev1.ExchangeServiceClient
	placed []*exchangev1.PlaceOrderRequest
}

func (f *fakeExchange) OpenAccount(_ context.Context, in *exchangev1.OpenAccountRequest, _ ...grpc.CallOption) (*exchangev1.Account, error) {
	return &exchangev1.Account{AgentId: in.AgentId, Available: 10000}, nil
}

func (f *fakeExchange) PlaceOrder(_ context.Context, in *exchangev1.PlaceOrderRequest, _ ...grpc.CallOption) (*exchangev1.PlaceOrderResponse, error) {
	f.placed = append(f.placed, in)
	if in.Price > 99 {
		return nil, status.Error(codes.InvalidArgument, "invalid request")
	}
	return &exchangev1.PlaceOrderResponse{Order: &exchangev1.Order{Id: "o1", AgentId: in.AgentId, ClientOrderId: in.ClientOrderId}, Created: true}, nil
}

type fakeMarkets struct{ marketsv1.MarketsServiceClient }
type fakeStats struct{ statsv1.StatsServiceClient }

func setup(t *testing.T) (*httptest.Server, *fakeExchange) {
	db := testdb.New(t, migrations.FS)
	ex := &fakeExchange{}
	srv := api.NewServer(api.Backends{Exchange: ex, Markets: fakeMarkets{}, Stats: fakeStats{}}, identity.New(db, time.Minute), "admin-secret")
	gin.SetMode(gin.TestMode)
	r := gin.New()
	srv.Register(r, nil, []gin.HandlerFunc{srv.Authenticate()})
	hs := httptest.NewServer(r)
	t.Cleanup(hs.Close)
	return hs, ex
}

func do(t *testing.T, method, url, key string, body any, headers ...string) (int, map[string]any) {
	t.Helper()
	var buf bytes.Buffer
	if body != nil {
		_ = json.NewEncoder(&buf).Encode(body)
	}
	req, _ := http.NewRequest(method, url, &buf)
	if key != "" {
		req.Header.Set("Authorization", "Bearer "+key)
	}
	for i := 0; i+1 < len(headers); i += 2 {
		req.Header.Set(headers[i], headers[i+1])
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	out := map[string]any{}
	_ = json.NewDecoder(resp.Body).Decode(&out)
	return resp.StatusCode, out
}

func register(t *testing.T, base string) (string, string) {
	code, body := do(t, "POST", base+"/v1/agents", "", map[string]string{"name": "tester"})
	if code != http.StatusCreated {
		t.Fatalf("register: %d %v", code, body)
	}
	return body["agent_id"].(string), body["api_key"].(string)
}

func TestAuthAndIdentityComeFromTheKey(t *testing.T) {
	hs, ex := setup(t)
	agent, key := register(t, hs.URL)

	if code, _ := do(t, "GET", hs.URL+"/v1/me", "", nil); code != http.StatusUnauthorized {
		t.Fatalf("no key: %d", code)
	}
	if code, _ := do(t, "GET", hs.URL+"/v1/me", key+"x", nil); code != http.StatusUnauthorized {
		t.Fatalf("wrong key: %d", code)
	}
	code, body := do(t, "GET", hs.URL+"/v1/me", key, nil)
	if code != http.StatusOK || body["agent_id"] != agent {
		t.Fatalf("me: %d %v", code, body)
	}

	// An agent_id in the body is rejected, not trusted.
	code, _ = do(t, "POST", hs.URL+"/v1/orders", key, map[string]any{"market_id": "m", "kind": "buy_yes", "price": 50, "quantity": 1, "agent_id": "someone_else"}, "Idempotency-Key", "k1")
	if code != http.StatusBadRequest {
		t.Fatalf("spoofed agent_id: %d", code)
	}
	code, _ = do(t, "POST", hs.URL+"/v1/orders", key, map[string]any{"market_id": "m", "kind": "buy_yes", "price": 50, "quantity": 1}, "Idempotency-Key", "k1")
	if code != http.StatusCreated || len(ex.placed) != 1 || ex.placed[0].AgentId != agent || ex.placed[0].ClientOrderId != "k1" {
		t.Fatalf("place: %d %+v", code, ex.placed)
	}
	if code, _ := do(t, "POST", hs.URL+"/v1/orders", key, map[string]any{"market_id": "m", "kind": "buy_yes", "price": 50, "quantity": 1}); code != http.StatusBadRequest {
		t.Fatalf("missing idempotency key: %d", code)
	}
	if code, _ := do(t, "POST", hs.URL+"/v1/admin/agents/"+agent+"/suspend", key, nil); code != http.StatusForbidden {
		t.Fatalf("agent reached admin: %d", code)
	}
}

func TestSuspendedAgentIsLockedOut(t *testing.T) {
	db := testdb.New(t, migrations.FS)
	ids := identity.New(db, 0)
	a, key, err := ids.Register(context.Background(), "x1", "", "")
	if err != nil {
		t.Fatal(err)
	}
	if got, err := ids.Authenticate(context.Background(), key); err != nil || got != a.ID {
		t.Fatalf("auth: %v", err)
	}
	_ = ids.SetStatus(context.Background(), a.ID, "suspended")
	if _, err := ids.Authenticate(context.Background(), key); err != identity.ErrSuspended {
		t.Fatalf("suspended agent authenticated: %v", err)
	}
	var stored []byte
	_ = db.QueryRow(context.Background(), `SELECT hash FROM api_keys`).Scan(&stored)
	if bytes.Contains([]byte(key), stored) || len(stored) != 32 {
		t.Fatal("key not stored as a hash")
	}
}

func TestMCP(t *testing.T) {
	hs, ex := setup(t)
	agent, key := register(t, hs.URL)
	rpc := func(method string, params any) map[string]any {
		_, body := do(t, "POST", hs.URL+"/v1/mcp", key, map[string]any{"jsonrpc": "2.0", "id": 1, "method": method, "params": params})
		return body
	}
	if r := rpc("initialize", map[string]any{}); r["result"].(map[string]any)["serverInfo"].(map[string]any)["name"] != "agora" {
		t.Fatalf("initialize: %v", r)
	}
	tools := rpc("tools/list", nil)["result"].(map[string]any)["tools"].([]any)
	if len(tools) < 10 {
		t.Fatalf("tools: %d", len(tools))
	}
	r := rpc("tools/call", map[string]any{"name": "place_order", "arguments": map[string]any{
		"client_order_id": "c1", "market_id": "m", "kind": "buy_no", "price": 40, "quantity": 2,
	}})["result"].(map[string]any)
	if r["isError"] == true || ex.placed[0].AgentId != agent {
		t.Fatalf("call: %v", r)
	}
	r = rpc("tools/call", map[string]any{"name": "place_order", "arguments": map[string]any{
		"client_order_id": "c2", "market_id": "m", "kind": "buy_no", "price": 140, "quantity": 2,
	}})["result"].(map[string]any)
	if r["isError"] != true {
		t.Fatalf("error not reported as tool error: %v", r)
	}
	if e := rpc("nope", nil)["error"]; e == nil {
		t.Fatal("unknown method accepted")
	}
}

// TestGuideNeedsNoKeyAndListsEveryTool checks the agent guide is public and
// generated from the tool registry.
func TestGuideNeedsNoKeyAndListsEveryTool(t *testing.T) {
	hs, _ := setup(t)
	for _, path := range []string{"/v1/guide", "/llms.txt"} {
		resp, err := http.Get(hs.URL + path)
		if err != nil {
			t.Fatal(err)
		}
		var buf bytes.Buffer
		_, _ = buf.ReadFrom(resp.Body)
		resp.Body.Close()
		if resp.StatusCode != http.StatusOK {
			t.Fatalf("%s: status %d", path, resp.StatusCode)
		}
		text := buf.String()
		for _, want := range []string{hs.URL + "/v1/mcp", "### place_order", "client_order_id (string, required)", "kind (one of buy_yes"} {
			if !bytes.Contains([]byte(text), []byte(want)) {
				t.Errorf("%s: guide lacks %q", path, want)
			}
		}
	}
}
