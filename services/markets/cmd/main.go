package main

import (
	"time"

	exchangev1 "github.com/AlexW6385/agora/gen/exchange/v1"
	marketsv1 "github.com/AlexW6385/agora/gen/markets/v1"
	"github.com/AlexW6385/agora/internal/contracts/events"
	"github.com/AlexW6385/agora/internal/platform/app"
	"github.com/AlexW6385/agora/internal/platform/config"
	"github.com/AlexW6385/agora/internal/platform/grpcx"
	platformkafka "github.com/AlexW6385/agora/internal/platform/kafka"
	"github.com/AlexW6385/agora/internal/platform/outbox"
	"github.com/AlexW6385/agora/services/markets/internal/repository"
	"github.com/AlexW6385/agora/services/markets/internal/service"
	"github.com/AlexW6385/agora/services/markets/internal/transport/grpcapi"
	"github.com/AlexW6385/agora/services/markets/migrations"
)

func main() {
	ctx, done := app.Start("markets")
	defer done()

	db := app.OpenDB(ctx, config.String("DATABASE_URL", "postgres://agora:agora@localhost:5432/markets?sslmode=disable"), migrations.FS)
	defer db.Close()
	repo := repository.New(db)

	exchangeConn, err := grpcx.Dial(config.String("EXCHANGE_GRPC_ADDR", "localhost:50061"), grpcx.ClientOptions{
		Timeout:      config.Duration("GRPC_CALL_TIMEOUT", 2*time.Second),
		Breaker:      grpcx.NewBreaker("exchange", config.Int("BREAKER_THRESHOLD", 5), config.Duration("BREAKER_COOLDOWN", 5*time.Second)),
		RetryMethods: []string{exchangev1.ExchangeService_PostBond_FullMethodName},
	})
	app.Must("dial exchange", err)
	defer exchangeConn.Close()

	svc := service.New(repo, service.ExchangeBonds{Client: exchangev1.NewExchangeServiceClient(exchangeConn)}, service.Config{
		Bond:            int64(config.Int("ORACLE_BOND", 500)),
		DisputeWindow:   config.Duration("DISPUTE_WINDOW", 24*time.Hour),
		ProposalTimeout: config.Duration("PROPOSAL_TIMEOUT", 7*24*time.Hour),
		MaxOpenMarkets:  config.Int("MAX_OPEN_MARKETS", 20),
		MaxHorizon:      config.Duration("MAX_HORIZON", 365*24*time.Hour),
		MinHorizon:      config.Duration("MIN_HORIZON", time.Minute),
		FeedHosts:       config.CSV("FEED_HOSTS", "api.coingecko.com,api.open-meteo.com"),
	})

	brokers := config.CSV("KAFKA_BROKERS", "localhost:9094")
	app.Must("ensure topic", platformkafka.EnsureTopic(ctx, brokers, events.MarketsTopic, config.Int("KAFKA_PARTITIONS", 6)))
	writer := platformkafka.NewWriter(brokers, events.MarketsTopic)
	defer writer.Close()
	go outbox.New(outbox.NewStore(db), writer, outbox.Config{Interval: config.Duration("OUTBOX_INTERVAL", 50*time.Millisecond)}).Run(ctx)

	go func() {
		t := time.NewTicker(config.Duration("LIFECYCLE_INTERVAL", time.Second))
		defer t.Stop()
		for {
			_, _ = svc.Tick(ctx)
			select {
			case <-ctx.Done():
				return
			case <-t.C:
			}
		}
	}()

	server, health := grpcx.NewServer()
	marketsv1.RegisterMarketsServiceServer(server, grpcapi.New(svc))
	app.ServeGRPC(ctx, server, health, config.String("GRPC_PORT", "50062"))
}
