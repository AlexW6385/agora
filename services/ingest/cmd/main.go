package main

import (
	"log/slog"
	"os"
	"time"

	marketsv1 "github.com/AlexW6385/agora/gen/markets/v1"
	"github.com/AlexW6385/agora/internal/platform/app"
	"github.com/AlexW6385/agora/internal/platform/config"
	"github.com/AlexW6385/agora/internal/platform/grpcx"
	"github.com/AlexW6385/agora/services/ingest/internal/feed"
	"github.com/AlexW6385/agora/services/ingest/internal/publisher"
	"github.com/AlexW6385/agora/services/ingest/internal/resolver"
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
			marketsv1.MarketsService_CreateMarket_FullMethodName, // idempotent by key
		},
	})
	app.Must("dial markets", err)
	defer conn.Close()

	markets := marketsv1.NewMarketsServiceClient(conn)
	reader := feed.NewClient(feed.Config{
		Hosts:   config.CSV("FEED_HOSTS", "api.coingecko.com,api.open-meteo.com"),
		Timeout: config.Duration("FEED_TIMEOUT", 5*time.Second),
	})
	r := resolver.New(markets, reader, config.Int("FEED_ATTEMPTS", 3), config.Duration("FEED_BACKOFF", time.Second))

	// Markets published on a schedule from real-world data; PUBLISH_TEMPLATES points at a
	// JSON file to replace the built-in ones, PUBLISH_MARKETS=false turns it off.
	raw := publisher.DefaultTemplates
	if path := config.String("PUBLISH_TEMPLATES", ""); path != "" {
		b, err := os.ReadFile(path)
		app.Must("read templates", err)
		raw = b
	}
	templates, err := publisher.Parse(raw)
	app.Must("parse templates", err)
	var pub *publisher.Publisher
	if config.String("PUBLISH_MARKETS", "true") == "true" {
		pub = publisher.New(markets, reader, templates)
	}

	t := time.NewTicker(config.Duration("INGEST_INTERVAL", 30*time.Second))
	defer t.Stop()
	for {
		if pub != nil {
			if _, err := pub.Once(ctx); err != nil {
				slog.ErrorContext(ctx, "publish pass", "error", err)
			}
		}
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
