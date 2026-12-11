package main

import (
	"time"

	exchangev1 "github.com/AlexW6385/agora/gen/exchange/v1"
	"github.com/AlexW6385/agora/internal/contracts/events"
	"github.com/AlexW6385/agora/internal/platform/app"
	"github.com/AlexW6385/agora/internal/platform/config"
	"github.com/AlexW6385/agora/internal/platform/grpcx"
	platformkafka "github.com/AlexW6385/agora/internal/platform/kafka"
	"github.com/AlexW6385/agora/internal/platform/outbox"
	"github.com/AlexW6385/agora/services/exchange/internal/consumer"
	"github.com/AlexW6385/agora/services/exchange/internal/jobs"
	"github.com/AlexW6385/agora/services/exchange/internal/maker"
	"github.com/AlexW6385/agora/services/exchange/internal/repository"
	"github.com/AlexW6385/agora/services/exchange/internal/transport/grpcapi"
	"github.com/AlexW6385/agora/services/exchange/migrations"
)

func main() {
	ctx, done := app.Start("exchange")
	defer done()

	db := app.OpenDB(ctx, config.String("DATABASE_URL", "postgres://agora:agora@localhost:5432/exchange?sslmode=disable"), migrations.FS)
	defer db.Close()
	repo := repository.New(db)
	repo.SetMaxBatch(config.Int("PLACE_MAX_BATCH", repository.DefaultMaxBatch))

	brokers := config.CSV("KAFKA_BROKERS", "localhost:9094")
	partitions := config.Int("KAFKA_PARTITIONS", 6)
	app.Must("ensure topic", platformkafka.EnsureTopic(ctx, brokers, events.ExchangeTopic, partitions))
	app.Must("ensure topic", platformkafka.EnsureTopic(ctx, brokers, events.MarketsTopic, partitions))
	writer := platformkafka.NewWriter(brokers, events.ExchangeTopic)
	defer writer.Close()
	go outbox.New(outbox.NewStore(db), writer, outbox.Config{
		Interval:  config.Duration("OUTBOX_INTERVAL", 50*time.Millisecond),
		BatchSize: config.Int("OUTBOX_BATCH_SIZE", 200),
	}).Run(ctx)

	dlq := platformkafka.NewWriter(brokers, events.MarketsTopic+events.DeadLetterSuffix)
	defer dlq.Close()
	reader := platformkafka.NewReader(brokers, events.MarketsTopic, "exchange")
	defer reader.Close()
	go func() {
		_ = platformkafka.Consume(ctx, reader, consumer.New(repo, config.Int("SETTLE_BATCH", 500)).Handle, platformkafka.ConsumerConfig{DeadLetter: dlq})
	}()

	go jobs.DailyIncome(ctx, repo, int64(config.Int("DAILY_INCOME", 100)), config.Duration("DAILY_INCOME_CHECK", time.Minute))

	// The platform makes a market in every event it publishes (LMSR ladder).
	if config.String("MAKER_ENABLED", "true") == "true" {
		go maker.New(repo, maker.Config{
			B:      config.Float("MAKER_B", maker.DefaultConfig.B),
			Levels: config.Int("MAKER_LEVELS", maker.DefaultConfig.Levels),
			Size:   int64(config.Int("MAKER_SIZE", int(maker.DefaultConfig.Size))),
		}).Run(ctx, config.Duration("MAKER_INTERVAL", time.Second))
	}

	server, health := grpcx.NewServer()
	exchangev1.RegisterExchangeServiceServer(server, grpcapi.New(repo, grpcapi.Config{
		StartingStake: int64(config.Int("STARTING_STAKE", 10_000)),
		Limits: repository.Limits{
			MaxQuantity:   int64(config.Int("MAX_ORDER_QUANTITY", 10_000)),
			MaxOpenOrders: config.Int("MAX_OPEN_ORDERS", 200),
		},
	}))
	app.ServeGRPC(ctx, server, health, config.String("GRPC_PORT", "50061"))
}
