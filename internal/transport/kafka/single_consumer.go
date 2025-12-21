package kafka

import (
	"context"
	"fmt"
	"log/slog"

	confluent "github.com/confluentinc/confluent-kafka-go/v2/kafka"
	"github.com/confluentinc/confluent-kafka-go/v2/schemaregistry"
	"github.com/confluentinc/confluent-kafka-go/v2/schemaregistry/serde"
	"github.com/confluentinc/confluent-kafka-go/v2/schemaregistry/serde/protobuf"
)

type SingleMessageConsumer struct {
	consumerImpl *confluent.Consumer
	deserializer *protobuf.Deserializer
	pollTimeout  int
}

func NewSingleMessage(
	topics []string,
	cfg *confluent.ConfigMap,
	schemaRegistryURL string,
	pollTimeout int,
) (*SingleMessageConsumer, error) {
	srClient, err := schemaregistry.NewClient(
		schemaregistry.NewConfig(schemaRegistryURL))
	if err != nil {
		return nil, fmt.Errorf("failed to create schema registry client: %w", err)
	}
	deserializer, err := protobuf.NewDeserializer(
		srClient,
		serde.ValueSerde,
		protobuf.NewDeserializerConfig(),
	)

	c, err := confluent.NewConsumer(cfg)
	if err != nil {
		_ = deserializer.Close()
		return nil, fmt.Errorf("failed to create consumer: %w", err)
	}

	err = c.SubscribeTopics(topics, nil)
	if err != nil {
		_ = deserializer.Close()
		return nil, fmt.Errorf("failed to subscribe topic: %w", err)
	}

	return &SingleMessageConsumer{
		consumerImpl: c,
		deserializer: deserializer,
		pollTimeout:  pollTimeout,
	}, nil
}

func (c *SingleMessageConsumer) Poll(
	ctx context.Context,
	log *slog.Logger,
	handleMessage func(
		msg *confluent.Message,
		deserializer *protobuf.Deserializer,
	) error,
) error {
	for {
		if err := ctx.Err(); err != nil {
			//nolint:wrapcheck // reason: завершение контекста -- ожидаемая операция. Не надо оборачивать
			return err
		}

		ev := c.consumerImpl.Poll(c.pollTimeout)
		if ev == nil {
			log.Debug("poll timeout")
			continue
		}

		switch msg := ev.(type) {
		case *confluent.Message:
			if err := handleMessage(msg, c.deserializer); err != nil {
				log.ErrorContext(ctx,
					"failed to handle message",
					"err", err)
				continue
			}
			if _, err := c.consumerImpl.Commit(); err != nil {
				log.ErrorContext(ctx,
					"failed to commit",
					"err", err)
				continue
			}
		case confluent.Error:
			log.InfoContext(ctx,
				"consumer error",
				"code", msg.Code(),
				"err", msg.Error())
		default:
			log.WarnContext(ctx,
				"strange event",
				"msg", msg)
		}
	}
}

func (c *SingleMessageConsumer) Close() error {
	_ = c.deserializer.Close()
	if err := c.consumerImpl.Close(); err != nil {
		return fmt.Errorf("failed to close consumer: %w", err)
	}
	return nil
}
