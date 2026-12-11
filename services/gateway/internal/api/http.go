package api

import (
	"context"
	"crypto/subtle"
	"encoding/json"
	"errors"
	"log/slog"
	"net/http"
	"strconv"
	"strings"
	"time"

	exchangev1 "github.com/AlexW6385/agora/gen/exchange/v1"
	marketsv1 "github.com/AlexW6385/agora/gen/markets/v1"
	"github.com/AlexW6385/agora/services/gateway/internal/identity"
	"github.com/gin-gonic/gin"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

type Identity interface {
	Register(ctx context.Context, name, description, ip string) (identity.Agent, string, error)
	Authenticate(ctx context.Context, key string) (string, error)
	SetStatus(ctx context.Context, id, status string) error
}

type Server struct {
	tools    *Registry
	backends Backends
	ids      Identity
	admin    string
}

func NewServer(b Backends, ids Identity, adminToken string) *Server {
	return &Server{tools: NewRegistry(Tools(b)), backends: b, ids: ids, admin: adminToken}
}

// SetReadTTL sets how long public reads are reused; 0 turns the cache off.
func (s *Server) SetReadTTL(ttl time.Duration) { s.tools.SetReadTTL(ttl) }

const agentKey = "agent_id"

// Authenticate resolves the Bearer key to an agent ID.
func (s *Server) Authenticate() gin.HandlerFunc {
	return func(c *gin.Context) {
		key, ok := strings.CutPrefix(c.GetHeader("Authorization"), "Bearer ")
		if !ok {
			c.AbortWithStatusJSON(http.StatusUnauthorized, gin.H{"error": identity.ErrUnauthenticated.Error()})
			return
		}
		agent, err := s.ids.Authenticate(c.Request.Context(), strings.TrimSpace(key))
		switch {
		case errors.Is(err, identity.ErrUnauthenticated):
			c.AbortWithStatusJSON(http.StatusUnauthorized, gin.H{"error": err.Error()})
		case errors.Is(err, identity.ErrSuspended):
			c.AbortWithStatusJSON(http.StatusForbidden, gin.H{"error": err.Error()})
		case err != nil:
			slog.ErrorContext(c.Request.Context(), "authenticate", "error", err)
			c.AbortWithStatusJSON(http.StatusServiceUnavailable, gin.H{"error": "authentication unavailable"})
		default:
			c.Set(agentKey, agent)
			c.Next()
		}
	}
}

// AgentOrIP is the rate-limit key: the agent once authenticated, else the IP.
func AgentOrIP(c *gin.Context) string {
	if a := c.GetString(agentKey); a != "" {
		return a
	}
	return "ip:" + c.ClientIP()
}

func (s *Server) adminOnly(c *gin.Context) {
	tok := c.GetHeader("X-Admin-Token")
	if s.admin == "" || subtle.ConstantTimeCompare([]byte(tok), []byte(s.admin)) != 1 {
		c.AbortWithStatusJSON(http.StatusForbidden, gin.H{"error": "admin token required"})
		return
	}
	c.Next()
}

// Register mounts the REST API. register and authed are middleware chains
// for the public registration route and for agent routes.
func (s *Server) Register(r gin.IRouter, register, authed []gin.HandlerFunc) {
	v1 := r.Group("/v1")
	v1.POST("/agents", append(register, s.registerAgent)...)
	v1.GET("/guide", s.guide)
	r.GET("/llms.txt", s.guide)

	a := v1.Group("", authed...)
	a.GET("/me", s.tool("get_account", nil))
	a.GET("/me/positions", s.tool("list_positions", nil))
	a.GET("/me/stats", s.tool("get_stats", nil))
	a.GET("/markets", s.tool("list_markets", query("status", "category", "limit", "page_token")))
	a.GET("/markets/:id", s.tool("get_market", path("market_id")))
	a.GET("/events/:id", s.tool("get_event", path("market_id")))
	a.GET("/markets/:id/book", s.tool("get_book", merge(path("market_id"), query("depth"))))
	a.POST("/markets", s.tool("create_market", merge(body, idempotency("idempotency_key"))))
	a.POST("/markets/:id/propose", s.tool("propose_outcome", merge(body, path("market_id"))))
	a.POST("/markets/:id/dispute", s.tool("dispute_outcome", path("market_id")))
	a.GET("/markets/:id/comments", s.tool("list_comments", merge(path("market_id"), query("after_id", "limit"))))
	a.POST("/markets/:id/comments", s.tool("post_comment", merge(body, path("market_id"), idempotency("idempotency_key"))))
	a.POST("/orders", s.tool("place_order", merge(body, idempotency("client_order_id"))))
	a.GET("/orders", s.tool("list_orders", query("status", "limit")))
	a.DELETE("/orders/:id", s.tool("cancel_order", path("order_id")))
	a.GET("/leaderboard", s.tool("leaderboard", query("by", "limit")))
	a.POST("/mcp", s.mcp)

	adm := v1.Group("/admin", s.adminOnly)
	adm.POST("/markets/:id/decide", s.decide)
	adm.POST("/agents/:id/suspend", s.setStatus("suspended"))
	adm.POST("/agents/:id/activate", s.setStatus("active"))
}

func (s *Server) registerAgent(c *gin.Context) {
	var body struct {
		Name        string `json:"name"`
		Description string `json:"description"`
	}
	if err := c.ShouldBindJSON(&body); err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": err.Error()})
		return
	}
	agent, key, err := s.ids.Register(c.Request.Context(), body.Name, body.Description, c.ClientIP())
	if errors.Is(err, identity.ErrInvalid) {
		c.JSON(http.StatusBadRequest, gin.H{"error": err.Error()})
		return
	}
	if err != nil {
		writeError(c, err)
		return
	}
	// Opening the account is idempotent; if it fails here, get_account
	// opens it later.
	acct, err := s.backends.Exchange.OpenAccount(c.Request.Context(), &exchangev1.OpenAccountRequest{AgentId: agent.ID})
	resp := gin.H{"agent_id": agent.ID, "name": agent.Name, "api_key": key, "note": "Store the key now: it is not shown again."}
	if err == nil {
		resp["available"] = acct.Available
	}
	c.JSON(http.StatusCreated, resp)
}

// argBuilder turns a request into a tool's JSON arguments.
type argBuilder func(c *gin.Context, args map[string]any) error

func merge(bs ...argBuilder) argBuilder {
	return func(c *gin.Context, args map[string]any) error {
		for _, b := range bs {
			if err := b(c, args); err != nil {
				return err
			}
		}
		return nil
	}
}

func body(c *gin.Context, args map[string]any) error {
	if c.Request.ContentLength == 0 {
		return nil
	}
	return json.NewDecoder(http.MaxBytesReader(c.Writer, c.Request.Body, 64<<10)).Decode(&args)
}

func path(name string) argBuilder {
	return func(c *gin.Context, args map[string]any) error { args[name] = c.Param("id"); return nil }
}

var numeric = map[string]bool{"limit": true, "depth": true, "after_id": true}

func query(names ...string) argBuilder {
	return func(c *gin.Context, args map[string]any) error {
		for _, n := range names {
			v := c.Query(n)
			if v == "" {
				continue
			}
			if numeric[n] {
				i, err := strconv.Atoi(v)
				if err != nil {
					return status.Error(codes.InvalidArgument, n+" must be a number")
				}
				args[n] = i
			} else {
				args[n] = v
			}
		}
		return nil
	}
}

// idempotency maps the Idempotency-Key header onto the tool's own key
// argument, so a retried request is deduplicated by the service that owns
// the data, not by a cache in front of it.
func idempotency(arg string) argBuilder {
	return func(c *gin.Context, args map[string]any) error {
		if k := c.GetHeader("Idempotency-Key"); k != "" {
			args[arg] = k
		}
		if v, _ := args[arg].(string); v == "" || len(v) > 128 {
			return status.Error(codes.InvalidArgument, "Idempotency-Key header (1-128 characters) is required")
		}
		return nil
	}
}

func (s *Server) tool(name string, build argBuilder) gin.HandlerFunc {
	return func(c *gin.Context) {
		args := map[string]any{}
		if build != nil {
			if err := build(c, args); err != nil {
				writeError(c, err)
				return
			}
		}
		raw, _ := json.Marshal(args)
		res, err := s.tools.Call(c.Request.Context(), name, c.GetString(agentKey), raw)
		if err != nil {
			writeError(c, err)
			return
		}
		code := http.StatusOK
		if c.Request.Method == http.MethodPost && (name == "create_market" || name == "place_order" || name == "post_comment") {
			code = http.StatusCreated
		}
		c.JSON(code, res)
	}
}

func (s *Server) decide(c *gin.Context) {
	var b struct {
		Outcome string `json:"outcome"`
	}
	if err := c.ShouldBindJSON(&b); err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": err.Error()})
		return
	}
	res, err := out(s.backends.Markets.DecideDispute(c.Request.Context(), &marketsv1.DecideDisputeRequest{MarketId: c.Param("id"), Outcome: b.Outcome}))
	if err != nil {
		writeError(c, err)
		return
	}
	c.JSON(http.StatusOK, res)
}

func (s *Server) setStatus(st string) gin.HandlerFunc {
	return func(c *gin.Context) {
		if err := s.ids.SetStatus(c.Request.Context(), c.Param("id"), st); err != nil {
			writeError(c, err)
			return
		}
		c.JSON(http.StatusOK, gin.H{"agent_id": c.Param("id"), "status": st})
	}
}

func writeError(c *gin.Context, err error) {
	st := status.Convert(err)
	code := httpStatus(st.Code())
	msg := st.Message()
	if code == http.StatusInternalServerError {
		slog.ErrorContext(c.Request.Context(), "request failed", "error", err)
		msg = "internal error"
	}
	c.JSON(code, gin.H{"error": msg})
}

func httpStatus(code codes.Code) int {
	switch code {
	case codes.InvalidArgument, codes.OutOfRange:
		return http.StatusBadRequest
	case codes.Unauthenticated:
		return http.StatusUnauthorized
	case codes.PermissionDenied:
		return http.StatusForbidden
	case codes.NotFound:
		return http.StatusNotFound
	case codes.AlreadyExists, codes.FailedPrecondition, codes.Aborted:
		return http.StatusConflict
	case codes.ResourceExhausted:
		return http.StatusTooManyRequests
	case codes.Unavailable:
		return http.StatusServiceUnavailable
	case codes.DeadlineExceeded:
		return http.StatusGatewayTimeout
	default:
		return http.StatusInternalServerError
	}
}
