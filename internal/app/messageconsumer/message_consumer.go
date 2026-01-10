package messageconsumer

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
	singleConsumerName = "single"
)

type App struct {
	cfg                   *config.Config
	log                   *slog.Logger
	singleMessageConsumer *kafka.SingleMessageConsumer
}

func New(log *slog.Logger, cfg *config.Config) (app *App, err error) {
	cSingle, err := kafka.NewSingleMessage(
		cfg.Topics,
		&confluent.ConfigMap{
			"auto.offset.reset":  "earliest", // при сбое читай с самого раннего смещения
			"bootstrap.servers":  cfg.Bootstrap,
			"enable.auto.commit": true,
			"group.id":           singleConsumerName,
			"session.timeout.ms": 6000, // если консьюмер не будет отвечать это время -- кафка начнет ребалансировку
		},
		cfg.SRURL,
		int(PollTimeout.Milliseconds()))
	if err != nil {
		return nil, fmt.Errorf("failed to create single message consumer: %w", err)
	}

	return &App{
		cfg:                   cfg,
		log:                   log,
		singleMessageConsumer: cSingle,
	}, nil
}

func (a *App) Close() error {
	if err := a.singleMessageConsumer.Close(); err != nil {
		return fmt.Errorf("failed to close single message consumer: %w", err)
	}
	return nil
}

func (a *App) Run(ctx context.Context, wg *sync.WaitGroup) {
	defer wg.Done()

	singleMessageHandler := func(
		raw *confluent.Message,
		deserializer *protobuf.Deserializer,
	) error {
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
			"single message consumer: received message",
			"msg", domainEvent)
		return nil
	}
	err := a.singleMessageConsumer.Poll(ctx, a.log, singleMessageHandler)
	if err != nil && !errors.Is(err, context.Canceled) {
		a.log.ErrorContext(
			ctx,
			"single message consumer: poll failed",
			"err", err)
	}
	a.log.InfoContext(ctx, "single message consumer: poll canceled")

}
