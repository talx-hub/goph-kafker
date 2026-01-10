package batchconsumer

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"sync"
	"time"

	confluent "github.com/confluentinc/confluent-kafka-go/v2/kafka"
	"github.com/confluentinc/confluent-kafka-go/v2/schemaregistry/serde/protobuf"

	"github.com/talx-hub/goph-kafker/internal/config"
	ordereventsv1 "github.com/talx-hub/goph-kafker/internal/gen/v1/event"
	"github.com/talx-hub/goph-kafker/internal/mapper"
	"github.com/talx-hub/goph-kafker/internal/transport/kafka"
)

const PollTimeout = 100 * time.Millisecond
const (
	batchConsumerName = "batch"
)

type App struct {
	cfg                  *config.Config
	log                  *slog.Logger
	batchMessageConsumer *kafka.BatchConsumer
}

func New(log *slog.Logger, cfg *config.Config) (app *App, err error) {
	const minMessageCount = 10
	cBatch, err := kafka.NewBatch(
		cfg.Topics,
		&confluent.ConfigMap{
			"auto.offset.reset":  "earliest",
			"bootstrap.servers":  cfg.Bootstrap,
			"enable.auto.commit": false,
			"group.id":           batchConsumerName,
			"session.timeout.ms": 6000,
			"fetch.min.bytes":    3 * 1024, // 3 KB
		},
		cfg.SRURL,
		minMessageCount,
		int(PollTimeout.Milliseconds()))
	if err != nil {
		return nil, fmt.Errorf("failed to create batch consumer: %w", err)
	}

	return &App{
		cfg:                  cfg,
		log:                  log,
		batchMessageConsumer: cBatch,
	}, nil
}

func (a *App) Close() error {
	if err := a.batchMessageConsumer.Close(); err != nil {
		return fmt.Errorf("failed to close batch message consumer: %w", err)
	}
	return nil
}

func (a *App) Run(ctx context.Context, wg *sync.WaitGroup) {
	defer wg.Done()

	batchMessageHandler := func(
		batch []*confluent.Message,
		deserializer *protobuf.Deserializer,
	) error {
		a.log.InfoContext(ctx,
			"batch message consumer: received batch",
			"count", len(batch))

		for i, raw := range batch {
			msg := &ordereventsv1.OrderEvent{}
			err := deserializer.DeserializeInto(a.cfg.Topics[0], raw.Value, msg)
			if err != nil {
				return fmt.Errorf("failed to deserialize message: %w", err)
			}

			domainEvent, err := mapper.FromProtoOrderEvent(msg)
			if err != nil {
				return fmt.Errorf("failed to map event: %w", err)
			}

			a.log.InfoContext(ctx,
				"message",
				"index", i,
				"msg", domainEvent)
		}

		return nil
	}
	err := a.batchMessageConsumer.Poll(ctx, a.log, batchMessageHandler)
	if err != nil && !errors.Is(err, context.Canceled) {
		a.log.ErrorContext(
			ctx,
			"batch message consumer: poll failed",
			"err", err)
	}
	a.log.InfoContext(ctx, "batch message consumer: poll canceled")
}
