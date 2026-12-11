package main

import (
	"context"
	"errors"
	"log/slog"
	"net/http"
	"time"

	exchangev1 "github.com/AlexW6385/agora/gen/exchange/v1"
	marketsv1 "github.com/AlexW6385/agora/gen/markets/v1"
	statsv1 "github.com/AlexW6385/agora/gen/stats/v1"
	"github.com/AlexW6385/agora/internal/platform/app"
	"github.com/AlexW6385/agora/internal/platform/config"
	"github.com/AlexW6385/agora/internal/platform/grpcx"
	"github.com/AlexW6385/agora/services/gateway/internal/api"
	"github.com/AlexW6385/agora/services/gateway/internal/identity"
	"github.com/AlexW6385/agora/services/gateway/migrations"
	"github.com/gin-gonic/gin"
	"github.com/go-redis/redis/v8"
	"go.opentelemetry.io/contrib/instrumentation/github.com/gin-gonic/gin/otelgin"
	"google.golang.org/grpc"
)

func main() {
	ctx, done := app.Start("gateway")
	defer done()

	db := app.OpenDB(ctx, config.String("DATABASE_URL", "postgres://agora:agora@localhost:5432/gateway?sslmode=disable"), migrations.FS)
	defer db.Close()

	timeout := config.Duration("GRPC_CALL_TIMEOUT", 5*time.Second)
	dial := func(name, addr string, retry ...string) *grpc.ClientConn {
		conn, err := grpcx.Dial(addr, grpcx.ClientOptions{
			Timeout: timeout, RetryMethods: retry,
			Breaker: grpcx.NewBreaker(name, config.Int("BREAKER_THRESHOLD", 20), config.Duration("BREAKER_COOLDOWN", 5*time.Second)),
		})
		app.Must("dial "+name, err)
		return conn
	}
	// Placement and creation are idempotent by the agent's key, so they are
	// safe to retry on UNAVAILABLE like the reads.
	exchangeConn := dial("exchange", config.String("EXCHANGE_GRPC_ADDR", "localhost:50061"),
		exchangev1.ExchangeService_OpenAccount_FullMethodName, exchangev1.ExchangeService_GetBook_FullMethodName,
		exchangev1.ExchangeService_PlaceOrder_FullMethodName, exchangev1.ExchangeService_ListOrders_FullMethodName,
		exchangev1.ExchangeService_ListPositions_FullMethodName, exchangev1.ExchangeService_CancelOrder_FullMethodName)
	defer exchangeConn.Close()
	marketsConn := dial("markets", config.String("MARKETS_GRPC_ADDR", "localhost:50062"),
		marketsv1.MarketsService_ListMarkets_FullMethodName, marketsv1.MarketsService_GetMarket_FullMethodName,
		marketsv1.MarketsService_CreateMarket_FullMethodName,
		marketsv1.MarketsService_PostComment_FullMethodName, marketsv1.MarketsService_ListComments_FullMethodName)
	defer marketsConn.Close()
	statsConn := dial("stats", config.String("STATS_GRPC_ADDR", "localhost:50063"),
		statsv1.StatsService_Leaderboard_FullMethodName, statsv1.StatsService_GetAgentStats_FullMethodName)
	defer statsConn.Close()

	rdb := redis.NewClient(&redis.Options{Addr: config.String("REDIS_ADDR", "localhost:6379")})
	defer rdb.Close()

	srv := api.NewServer(api.Backends{
		Exchange: exchangev1.NewExchangeServiceClient(exchangeConn),
		Markets:  marketsv1.NewMarketsServiceClient(marketsConn),
		Stats:    statsv1.NewStatsServiceClient(statsConn),
	}, identity.New(db, config.Duration("KEY_CACHE_TTL", 30*time.Second)), config.String("ADMIN_TOKEN", ""))

	srv.SetReadTTL(config.Duration("READ_CACHE_TTL", api.DefaultReadTTL))

	gin.SetMode(gin.ReleaseMode)
	router := gin.New()
	router.GET("/healthz", func(c *gin.Context) { c.Status(http.StatusOK) })
	base := router.Group("/", gin.Recovery(), otelgin.Middleware("gateway"), api.Observe())
	ip := func(c *gin.Context) string { return c.ClientIP() }
	srv.Register(base,
		[]gin.HandlerFunc{api.RateLimit(rdb, "register", config.Int("REGISTER_PER_HOUR", 5), time.Hour, ip)},
		[]gin.HandlerFunc{
			api.RateLimit(rdb, "ip", config.Int("IP_PER_MINUTE", 3000), time.Minute, ip),
			srv.Authenticate(),
			api.RateLimit(rdb, "agent", config.Int("AGENT_PER_MINUTE", 600), time.Minute, api.AgentOrIP),
		})

	server := &http.Server{
		Addr:              ":" + config.String("HTTP_PORT", "8080"),
		Handler:           router,
		ReadHeaderTimeout: 5 * time.Second,
		WriteTimeout:      30 * time.Second,
	}
	go func() {
		<-ctx.Done()
		time.Sleep(config.Duration("SHUTDOWN_DELAY", 0))
		shutdownCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		_ = server.Shutdown(shutdownCtx)
	}()
	slog.Info("http server started", "addr", server.Addr)
	if err := server.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
		slog.Error("http server stopped", "error", err)
	}
}
