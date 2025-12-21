package kafka

import (
	"context"
	"errors"
	"fmt"
	"log/slog"

	confluent "github.com/confluentinc/confluent-kafka-go/v2/kafka"
	"github.com/confluentinc/confluent-kafka-go/v2/schemaregistry"
	"github.com/confluentinc/confluent-kafka-go/v2/schemaregistry/serde"
	"github.com/confluentinc/confluent-kafka-go/v2/schemaregistry/serde/protobuf"
)

type BatchConsumer struct {
	consumerImpl *confluent.Consumer
	deserializer *protobuf.Deserializer
	minBatchSize int
	pollTimeout  int
}

func NewBatch(
	topics []string,
	cfg *confluent.ConfigMap,
	schemaRegistryURL string,
	minBatchSize, pollTimeout int,
) (*BatchConsumer, error) {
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
	if err != nil {
		return nil, fmt.Errorf("failed to create deserializer: %w", err)
	}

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

	return &BatchConsumer{
		consumerImpl: c,
		deserializer: deserializer,
		minBatchSize: minBatchSize,
		pollTimeout:  pollTimeout,
	}, nil
}

func (c *BatchConsumer) Poll(
	ctx context.Context,
	log *slog.Logger,
	handleBatch func(
		batch []*confluent.Message,
		deserializer *protobuf.Deserializer,
	) error,
) error {
	batch := make([]*confluent.Message, 0, c.minBatchSize)

	for {
		if err := ctx.Err(); err != nil {
			if len(batch) == 0 {
				//nolint:wrapcheck // reason: завершение контекста -- ожидаемая операция. Не надо оборачивать
				return err
			}
			if err := handleBatch(batch, c.deserializer); err != nil {
				return fmt.Errorf("failed to handle last batch: %w", err)
			}
			if _, err := c.consumerImpl.Commit(); err != nil {
				return fmt.Errorf("failed to commit last batch: %w", err)
			}
			return err
		}

		ev := c.consumerImpl.Poll(c.pollTimeout)
		if ev == nil {
			log.Debug("poll timeout")
			continue
		}

		switch msg := ev.(type) {
		case *confluent.Message:
			batch = append(batch, msg)
			if len(batch) < c.minBatchSize {
				continue
			}
			if err := handleBatch(batch, c.deserializer); err != nil {
				log.ErrorContext(ctx,
					"failed to handle batch",
					"err", err)
				log.ErrorContext(ctx,
					"discarding batch")
				batch = batch[:0]
				continue
			}
			if _, err := c.consumerImpl.Commit(); err != nil {
				log.ErrorContext(ctx,
					"failed to commit batch",
					"err", err)
				continue
			}
			batch = batch[:0]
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

func (c *BatchConsumer) Close() error {
	errDsrz := c.deserializer.Close()
	if errDsrz != nil {
		errDsrz = fmt.Errorf("failed to close deserializer: %w", errDsrz)
	}
	errCsmr := c.consumerImpl.Close()
	if errCsmr != nil {
		errCsmr = fmt.Errorf("failed to close consumer: %w", errCsmr)
	}

	//nolint:wrapcheck // reason: errors already wrapped
	return errors.Join(errDsrz, errCsmr)
}
