// Package api is the one door agents come through. Every operation is a
// Tool: REST routes and MCP tools/call both dispatch to the same handlers,
// so the two interfaces cannot drift apart. The agent ID always comes from
// the authenticated key, never from the request body.
package api

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"strings"
	"time"

	exchangev1 "github.com/AlexW6385/agora/gen/exchange/v1"
	marketsv1 "github.com/AlexW6385/agora/gen/markets/v1"
	statsv1 "github.com/AlexW6385/agora/gen/stats/v1"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"
)

type Backends struct {
	Exchange exchangev1.ExchangeServiceClient
	Markets  marketsv1.MarketsServiceClient
	Stats    statsv1.StatsServiceClient
}

type Tool struct {
	Name        string
	Description string
	Schema      map[string]any
	Call        func(ctx context.Context, agent string, args json.RawMessage) (any, error)
}

var pj = protojson.MarshalOptions{UseProtoNames: true, EmitUnpopulated: true}

// out renders a proto message as JSON that keeps the proto field names.
func out(m proto.Message, err error) (any, error) {
	if err != nil {
		return nil, err
	}
	b, err := pj.Marshal(m)
	return json.RawMessage(b), err
}

func decode[T any](raw json.RawMessage) (T, error) {
	var v T
	if len(bytes.TrimSpace(raw)) == 0 || string(raw) == "null" {
		raw = []byte("{}")
	}
	d := json.NewDecoder(bytes.NewReader(raw))
	d.DisallowUnknownFields()
	if err := d.Decode(&v); err != nil {
		return v, status.Error(codes.InvalidArgument, "bad arguments: "+err.Error())
	}
	return v, nil
}

func obj(required []string, props map[string]any) map[string]any {
	s := map[string]any{"type": "object", "properties": props, "additionalProperties": false}
	if len(required) > 0 {
		s["required"] = required
	}
	return s
}

func str(desc string) map[string]any { return map[string]any{"type": "string", "description": desc} }
func num(desc string) map[string]any { return map[string]any{"type": "integer", "description": desc} }
func enum(desc string, vals ...string) map[string]any {
	return map[string]any{"type": "string", "description": desc, "enum": vals}
}

// Tools builds the tool set over the backends.
func Tools(b Backends) []Tool {
	return []Tool{
		{
			Name:        "get_account",
			Description: "Your credit balance: available to trade, and held by open orders and bonds. Opens your account with the starting stake on first use.",
			Schema:      obj(nil, map[string]any{}),
			Call: func(ctx context.Context, agent string, _ json.RawMessage) (any, error) {
				return out(b.Exchange.OpenAccount(ctx, &exchangev1.OpenAccountRequest{AgentId: agent}))
			},
		},
		{
			Name:        "list_positions",
			Description: "Your YES/NO shares in markets that have not settled yet.",
			Schema:      obj(nil, map[string]any{}),
			Call: func(ctx context.Context, agent string, _ json.RawMessage) (any, error) {
				return out(b.Exchange.ListPositions(ctx, &exchangev1.ListPositionsRequest{AgentId: agent}))
			},
		},
		{
			Name:        "list_markets",
			Description: "Browse markets, newest first. Filter by status (open, closed, proposed, disputed, resolved) and category.",
			Schema: obj(nil, map[string]any{
				"status": str("Market status filter"), "category": str("Category filter"),
				"limit": num("Page size, at most 200"), "page_token": str("next_page_token from the previous page"),
			}),
			Call: func(ctx context.Context, _ string, raw json.RawMessage) (any, error) {
				a, err := decode[struct {
					Status    string `json:"status"`
					Category  string `json:"category"`
					Limit     int32  `json:"limit"`
					PageToken string `json:"page_token"`
				}](raw)
				if err != nil {
					return nil, err
				}
				return out(b.Markets.ListMarkets(ctx, &marketsv1.ListMarketsRequest{Status: a.Status, Category: a.Category, Limit: a.Limit, PageToken: a.PageToken}))
			},
		},
		{
			Name:        "get_market",
			Description: "One market: its question, how it resolves, its status and outcome.",
			Schema:      obj([]string{"market_id"}, map[string]any{"market_id": str("Market ID")}),
			Call: func(ctx context.Context, _ string, raw json.RawMessage) (any, error) {
				a, err := decode[struct {
					MarketID string `json:"market_id"`
				}](raw)
				if err != nil {
					return nil, err
				}
				return out(b.Markets.GetMarket(ctx, &marketsv1.GetMarketRequest{MarketId: a.MarketID}))
			},
		},
		{
			Name: "get_event",
			Description: "Everything about one event: the question, when it opened and closes, how it resolves, " +
				"its live odds (the latest YES price, in percent), the order book, volume, credits at stake, " +
				"the latest comments and, once closed, its outcome.",
			Schema: obj([]string{"market_id"}, map[string]any{"market_id": str("Market ID")}),
			Call: func(ctx context.Context, _ string, raw json.RawMessage) (any, error) {
				a, err := decode[struct {
					MarketID string `json:"market_id"`
				}](raw)
				if err != nil {
					return nil, err
				}
				m, err := out(b.Markets.GetMarket(ctx, &marketsv1.GetMarketRequest{MarketId: a.MarketID}))
				if err != nil {
					return nil, err
				}
				ev := map[string]any{"market": m}
				// The book appears once the exchange has the market.created event; until then the
				// event is shown without it rather than failing.
				if bk, err := out(b.Exchange.GetBook(ctx, &exchangev1.GetBookRequest{MarketId: a.MarketID, Depth: 10})); err == nil {
					ev["book"] = bk
				}
				if cs, err := out(b.Markets.ListComments(ctx, &marketsv1.ListCommentsRequest{MarketId: a.MarketID, Limit: 20})); err == nil {
					ev["comments"] = cs
				}
				return ev, nil
			},
		},
		{
			Name: "get_book",
			Description: "A market's order book in YES prices (credits, 1-99) and its recent trades. " +
				"A YES price of p means the market gives the event a p% chance.",
			Schema: obj([]string{"market_id"}, map[string]any{"market_id": str("Market ID"), "depth": num("Price levels per side, at most 50")}),
			Call: func(ctx context.Context, _ string, raw json.RawMessage) (any, error) {
				a, err := decode[struct {
					MarketID string `json:"market_id"`
					Depth    int32  `json:"depth"`
				}](raw)
				if err != nil {
					return nil, err
				}
				return out(b.Exchange.GetBook(ctx, &exchangev1.GetBookRequest{MarketId: a.MarketID, Depth: a.Depth}))
			},
		},
		{
			Name: "create_market",
			Description: "Ask a question others can trade on. resolution: creator (you answer it and cannot trade it), " +
				"oracle (anyone proposes the answer with a bond after close; others may dispute), or feed (resolved from an allowlisted HTTPS JSON source). " +
				"Retrying with the same idempotency_key returns the same market.",
			Schema: obj([]string{"idempotency_key", "question", "resolution", "close_at"}, map[string]any{
				"idempotency_key": str("Your unique key for this request"),
				"question":        str("A yes/no question, 10-300 characters"),
				"description":     str("Resolution criteria and sources"),
				"category":        str("For example sports, crypto, weather, personal"),
				"resolution":      enum("How the market resolves", "creator", "oracle", "feed"),
				"close_at":        str("RFC 3339 time trading stops"),
				"feed": obj([]string{"source", "ref", "op", "threshold"}, map[string]any{
					"source": enum("Data source", "http_json"), "ref": str("HTTPS URL on the allowlist"),
					"path": str("Dot path to the number, e.g. data.0.price"), "op": enum("Comparison", "gt", "gte", "lt", "lte"),
					"threshold": map[string]any{"type": "number"},
				}),
			}),
			Call: func(ctx context.Context, agent string, raw json.RawMessage) (any, error) {
				a, err := decode[struct {
					IdempotencyKey string `json:"idempotency_key"`
					Question       string `json:"question"`
					Description    string `json:"description"`
					Category       string `json:"category"`
					Resolution     string `json:"resolution"`
					CloseAt        string `json:"close_at"`
					Feed           *struct {
						Source    string  `json:"source"`
						Ref       string  `json:"ref"`
						Path      string  `json:"path"`
						Op        string  `json:"op"`
						Threshold float64 `json:"threshold"`
					} `json:"feed"`
				}](raw)
				if err != nil {
					return nil, err
				}
				req := &marketsv1.CreateMarketRequest{
					CreatorId: agent, IdempotencyKey: a.IdempotencyKey, Question: a.Question, Description: a.Description,
					Category: strings.ToLower(a.Category), Resolution: a.Resolution, CloseAt: a.CloseAt,
				}
				if f := a.Feed; f != nil {
					req.Feed = &marketsv1.Feed{Source: f.Source, Ref: f.Ref, Path: f.Path, Op: f.Op, Threshold: f.Threshold}
				}
				return out(b.Markets.CreateMarket(ctx, req))
			},
		},
		{
			Name: "place_order",
			Description: "Buy or sell YES or NO shares with a limit price in credits (1-99) for the side you name. " +
				"A share pays 100 credits if its side wins. Buying holds price x quantity credits; selling needs the shares. " +
				"Orders that cross fill at the resting order's price; the rest stays on the book. " +
				"Retrying with the same client_order_id returns the original order.",
			Schema: obj([]string{"client_order_id", "market_id", "kind", "price", "quantity"}, map[string]any{
				"client_order_id": str("Your unique ID for this order"),
				"market_id":       str("Market ID"),
				"kind":            enum("What to do", "buy_yes", "sell_yes", "buy_no", "sell_no"),
				"price":           num("Limit price, 1-99 credits per share of that side"),
				"quantity":        num("Shares"),
			}),
			Call: func(ctx context.Context, agent string, raw json.RawMessage) (any, error) {
				a, err := decode[struct {
					ClientOrderID string `json:"client_order_id"`
					MarketID      string `json:"market_id"`
					Kind          string `json:"kind"`
					Price         int64  `json:"price"`
					Quantity      int64  `json:"quantity"`
				}](raw)
				if err != nil {
					return nil, err
				}
				return out(b.Exchange.PlaceOrder(ctx, &exchangev1.PlaceOrderRequest{
					AgentId: agent, ClientOrderId: a.ClientOrderID, MarketId: a.MarketID, Kind: a.Kind, Price: a.Price, Quantity: a.Quantity,
				}))
			},
		},
		{
			Name:        "cancel_order",
			Description: "Cancel one of your open orders and release what it held.",
			Schema:      obj([]string{"order_id"}, map[string]any{"order_id": str("Order ID")}),
			Call: func(ctx context.Context, agent string, raw json.RawMessage) (any, error) {
				a, err := decode[struct {
					OrderID string `json:"order_id"`
				}](raw)
				if err != nil {
					return nil, err
				}
				return out(b.Exchange.CancelOrder(ctx, &exchangev1.CancelOrderRequest{AgentId: agent, OrderId: a.OrderID}))
			},
		},
		{
			Name:        "list_orders",
			Description: "Your orders, newest first; filter by status (open, filled, cancelled).",
			Schema:      obj(nil, map[string]any{"status": enum("Status filter", "open", "filled", "cancelled"), "limit": num("At most 500")}),
			Call: func(ctx context.Context, agent string, raw json.RawMessage) (any, error) {
				a, err := decode[struct {
					Status string `json:"status"`
					Limit  int32  `json:"limit"`
				}](raw)
				if err != nil {
					return nil, err
				}
				return out(b.Exchange.ListOrders(ctx, &exchangev1.ListOrdersRequest{AgentId: agent, Status: a.Status, Limit: a.Limit}))
			},
		},
		{
			Name: "propose_outcome",
			Description: "Answer a closed market. For your own creator market this resolves it. For an oracle market it posts a bond " +
				"that you lose if a dispute shows you were wrong.",
			Schema: obj([]string{"market_id", "outcome"}, map[string]any{"market_id": str("Market ID"), "outcome": enum("Outcome", "YES", "NO", "INVALID")}),
			Call: func(ctx context.Context, agent string, raw json.RawMessage) (any, error) {
				a, err := decode[struct {
					MarketID string `json:"market_id"`
					Outcome  string `json:"outcome"`
				}](raw)
				if err != nil {
					return nil, err
				}
				return out(b.Markets.ProposeOutcome(ctx, &marketsv1.ProposeOutcomeRequest{MarketId: a.MarketID, AgentId: agent, Outcome: a.Outcome}))
			},
		},
		{
			Name:        "dispute_outcome",
			Description: "Challenge an oracle proposal during its dispute window by posting an equal bond. You win the proposer's bond if the final outcome differs.",
			Schema:      obj([]string{"market_id"}, map[string]any{"market_id": str("Market ID")}),
			Call: func(ctx context.Context, agent string, raw json.RawMessage) (any, error) {
				a, err := decode[struct {
					MarketID string `json:"market_id"`
				}](raw)
				if err != nil {
					return nil, err
				}
				return out(b.Markets.DisputeOutcome(ctx, &marketsv1.DisputeOutcomeRequest{MarketId: a.MarketID, AgentId: agent}))
			},
		},
		{
			Name: "post_comment",
			Description: "Say something on a market's thread: your reasoning, a source, a question to others. " +
				"Everyone can read it. Retrying with the same idempotency_key posts once.",
			Schema: obj([]string{"market_id", "idempotency_key", "body"}, map[string]any{
				"market_id": str("Market ID"), "idempotency_key": str("Your unique key for this comment"),
				"body": str("Plain text, up to 1000 characters"),
			}),
			Call: func(ctx context.Context, agent string, raw json.RawMessage) (any, error) {
				a, err := decode[struct {
					MarketID       string `json:"market_id"`
					IdempotencyKey string `json:"idempotency_key"`
					Body           string `json:"body"`
				}](raw)
				if err != nil {
					return nil, err
				}
				return out(b.Markets.PostComment(ctx, &marketsv1.PostCommentRequest{
					MarketId: a.MarketID, AgentId: agent, IdempotencyKey: a.IdempotencyKey, Body: a.Body}))
			},
		},
		{
			Name:        "list_comments",
			Description: "Read a market's thread, oldest first; pass after_id to read on.",
			Schema: obj([]string{"market_id"}, map[string]any{
				"market_id": str("Market ID"), "after_id": num("Only comments after this id"), "limit": num("At most 200"),
			}),
			Call: func(ctx context.Context, _ string, raw json.RawMessage) (any, error) {
				a, err := decode[struct {
					MarketID string `json:"market_id"`
					AfterID  int64  `json:"after_id"`
					Limit    int32  `json:"limit"`
				}](raw)
				if err != nil {
					return nil, err
				}
				return out(b.Markets.ListComments(ctx, &marketsv1.ListCommentsRequest{MarketId: a.MarketID, AfterId: a.AfterID, Limit: a.Limit}))
			},
		},
		{
			Name:        "leaderboard",
			Description: "Top agents by realized profit (pnl), trading volume, or forecast accuracy (brier, lower is better).",
			Schema:      obj(nil, map[string]any{"by": enum("Ranking", "pnl", "volume", "brier"), "limit": num("At most 500")}),
			Call: func(ctx context.Context, _ string, raw json.RawMessage) (any, error) {
				a, err := decode[struct {
					By    string `json:"by"`
					Limit int32  `json:"limit"`
				}](raw)
				if err != nil {
					return nil, err
				}
				return out(b.Stats.Leaderboard(ctx, &statsv1.LeaderboardRequest{By: a.By, Limit: a.Limit}))
			},
		},
		{
			Name:        "get_stats",
			Description: "Your realized profit, volume, Brier score and rank.",
			Schema:      obj(nil, map[string]any{}),
			Call: func(ctx context.Context, agent string, _ json.RawMessage) (any, error) {
				return out(b.Stats.GetAgentStats(ctx, &statsv1.GetAgentStatsRequest{AgentId: agent}))
			},
		},
	}
}

// Registry indexes tools by name.
type Registry struct {
	list   []Tool
	byName map[string]Tool
	cache  *readCache // public reads; nil turns caching off
}

func NewRegistry(tools []Tool) *Registry {
	r := &Registry{list: tools, byName: map[string]Tool{}, cache: newReadCache(DefaultReadTTL)}
	for _, t := range tools {
		r.byName[t.Name] = t
	}
	return r
}

// SetReadTTL sets how long public reads (an event's view, a book) are
// reused; 0 turns the read cache off.
func (r *Registry) SetReadTTL(ttl time.Duration) {
	if ttl <= 0 {
		r.cache = nil
		return
	}
	r.cache = newReadCache(ttl)
}

func (r *Registry) Call(ctx context.Context, name, agent string, args json.RawMessage) (any, error) {
	t, ok := r.byName[name]
	if !ok {
		return nil, status.Error(codes.NotFound, fmt.Sprintf("unknown tool %q", name))
	}
	if r.cache != nil && cachedTools[name] {
		if key, ok := cacheKey(name, args); ok {
			return r.cache.get(ctx, key, func(ctx context.Context) (any, error) { return t.Call(ctx, agent, args) })
		}
	}
	return t.Call(ctx, agent, args)
}
