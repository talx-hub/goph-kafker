package kafka

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"time"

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
	gracefulCtx, cancel := context.WithCancel(ctx)
	defer cancel()

	var prepareToReturn = false
	stop := context.AfterFunc(ctx, func() {
		prepareToReturn = true
		batchGrowTO := time.Second * 3
		time.AfterFunc(batchGrowTO, cancel)
	})
	defer stop()

	batch := make([]*confluent.Message, 0, c.minBatchSize)
	for {
		select {
		case <-gracefulCtx.Done():
			return fmt.Errorf("failed to wait for batch grow: %w", ctx.Err())
		default:
		}

		ev := c.consumerImpl.Poll(c.pollTimeout)
		if ev == nil {
			log.Debug("poll timeout")
			continue
		}

		var msgInfo *confluent.Message
		switch msg := ev.(type) {
		case *confluent.Message:
			batch = append(batch, msg)
			if len(batch) < c.minBatchSize {
				continue
			}
			msgInfo = msg
		case confluent.Error:
			log.InfoContext(ctx,
				"consumer error",
				"code", msg.Code(),
				"err", msg.Error())
			continue
		default:
			log.WarnContext(ctx,
				"strange event",
				"msg", msg)
			continue
		}

		if err := handleBatch(batch, c.deserializer); err != nil {
			log.ErrorContext(ctx,
				"failed to handle batch",
				slog.Int("batch size", len(batch)),
				slog.String("topic", *msgInfo.TopicPartition.Topic),
				slog.Int("partition", int(msgInfo.TopicPartition.Partition)),
				slog.String("last offset", msgInfo.TopicPartition.Offset.String()),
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

		if prepareToReturn {
			return ctx.Err()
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
