package main

import (
	"time"

	marketsv1 "github.com/AlexW6385/agora/gen/markets/v1"
	"github.com/AlexW6385/agora/internal/platform/app"
	"github.com/AlexW6385/agora/internal/platform/config"
	"github.com/AlexW6385/agora/internal/platform/grpcx"
	"github.com/AlexW6385/agora/services/ingest/internal/feed"
	"github.com/AlexW6385/agora/services/ingest/internal/resolver"
	"log/slog"
)

func main() {
	ctx, done := app.Start("ingest")
	defer done()

	conn, err := grpcx.Dial(config.String("MARKETS_GRPC_ADDR", "localhost:50062"), grpcx.ClientOptions{
		Timeout: config.Duration("GRPC_CALL_TIMEOUT", 3*time.Second),
		Breaker: grpcx.NewBreaker("markets", 5, 5*time.Second),
		RetryMethods: []string{
			marketsv1.MarketsService_ListMarkets_FullMethodName,
			marketsv1.MarketsService_ProposeOutcome_FullMethodName,
		},
	})
	app.Must("dial markets", err)
	defer conn.Close()

	r := resolver.New(marketsv1.NewMarketsServiceClient(conn), feed.NewClient(feed.Config{
		Hosts:   config.CSV("FEED_HOSTS", "api.coingecko.com,api.open-meteo.com"),
		Timeout: config.Duration("FEED_TIMEOUT", 5*time.Second),
	}), config.Int("FEED_ATTEMPTS", 3), config.Duration("FEED_BACKOFF", time.Second))

	t := time.NewTicker(config.Duration("INGEST_INTERVAL", 30*time.Second))
	defer t.Stop()
	for {
		if n, err := r.Once(ctx); err != nil {
			slog.ErrorContext(ctx, "ingest pass", "error", err)
		} else if n > 0 {
			slog.InfoContext(ctx, "feed markets resolved", "count", n)
		}
		select {
		case <-ctx.Done():
			return
		case <-t.C:
		}
	}
}
