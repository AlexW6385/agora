package main

import (
	statsv1 "github.com/AlexW6385/agora/gen/stats/v1"
	"github.com/AlexW6385/agora/internal/contracts/events"
	"github.com/AlexW6385/agora/internal/platform/app"
	"github.com/AlexW6385/agora/internal/platform/config"
	"github.com/AlexW6385/agora/internal/platform/grpcx"
	platformkafka "github.com/AlexW6385/agora/internal/platform/kafka"
	"github.com/AlexW6385/agora/services/stats/internal/projector"
	"github.com/AlexW6385/agora/services/stats/internal/transport/grpcapi"
	"github.com/AlexW6385/agora/services/stats/migrations"
)

func main() {
	ctx, done := app.Start("stats")
	defer done()

	db := app.OpenDB(ctx, config.String("DATABASE_URL", "postgres://agora:agora@localhost:5432/stats?sslmode=disable"), migrations.FS)
	defer db.Close()
	p := projector.New(db)

	brokers := config.CSV("KAFKA_BROKERS", "localhost:9094")
	app.Must("ensure topic", platformkafka.EnsureTopic(ctx, brokers, events.ExchangeTopic, config.Int("KAFKA_PARTITIONS", 6)))
	dlq := platformkafka.NewWriter(brokers, events.ExchangeTopic+events.DeadLetterSuffix)
	defer dlq.Close()
	reader := platformkafka.NewReader(brokers, events.ExchangeTopic, "stats")
	defer reader.Close()
	go func() {
		_ = platformkafka.Consume(ctx, reader, p.Handle, platformkafka.ConsumerConfig{DeadLetter: dlq})
	}()

	server, health := grpcx.NewServer()
	statsv1.RegisterStatsServiceServer(server, grpcapi.New(p))
	app.ServeGRPC(ctx, server, health, config.String("GRPC_PORT", "50063"))
}
