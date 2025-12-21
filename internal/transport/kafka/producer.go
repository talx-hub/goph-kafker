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

	"github.com/talx-hub/goph-kafker/internal/config"
	"github.com/talx-hub/goph-kafker/internal/domain"
	"github.com/talx-hub/goph-kafker/internal/mapper"
)

type EventPublisher struct {
	log        *slog.Logger
	producer   *confluent.Producer
	serializer *protobuf.Serializer
	topic      string
}

func NewProducer(cfg *config.Config, log *slog.Logger, topic string) (*EventPublisher, error) {
	srClient, err := schemaregistry.NewClient(schemaregistry.NewConfig(cfg.SRURL))
	if err != nil {
		return nil, fmt.Errorf("failed to create schema registry client: %w", err)
	}
	serializer, err := protobuf.NewSerializer(
		srClient,
		serde.ValueSerde,
		protobuf.NewSerializerConfig(),
	)
	if err != nil {
		return nil, fmt.Errorf("failed to create serializer: %w", err)
	}

	p, err := confluent.NewProducer(
		&confluent.ConfigMap{
			"bootstrap.servers":  cfg.Bootstrap,
			"acks":               "all",
			"retries":            3,
			"enable.idempotence": false,
		},
	)
	if err != nil {
		_ = serializer.Close()
		return nil, fmt.Errorf("failed to create producer: %w", err)
	}
	return &EventPublisher{
		log:        log,
		producer:   p,
		serializer: serializer,
		topic:      topic,
	}, nil
}

func (p *EventPublisher) Publish(ctx context.Context, event domain.OrderEvent) error {
	p.log.InfoContext(
		ctx,
		"publishing",
		slog.Any("event", event),
	)
	msg, err := mapper.ToProtoOrderEvent(event)
	if err != nil {
		return fmt.Errorf("failed to map event to proto: %w", err)
	}
	payload, err := p.serializer.Serialize(p.topic, msg)
	if err != nil {
		return fmt.Errorf("failed to marshal proto: %w", err)
	}

	err = p.producer.Produce(
		&confluent.Message{
			TopicPartition: confluent.TopicPartition{
				Topic:     &p.topic,
				Partition: confluent.PartitionAny,
			},
			Key:   []byte(event.OrderID()),
			Value: payload,
		}, nil)
	if err != nil {
		return fmt.Errorf("failed to produce message: %w", err)
	}

	ctx, cancel := context.WithTimeout(ctx, 200*time.Millisecond)
	defer cancel()

	select {
	case <-ctx.Done():
		return ctx.Err()
	case e := <-p.producer.Events():
		m, ok := e.(*confluent.Message)
		if !ok {
			return errors.New("failed to cast delivery event")
		}
		if m.TopicPartition.Error != nil {
			return fmt.Errorf("broker responded with error: %w", m.TopicPartition.Error)
		}
		return nil
	}
}

func (p *EventPublisher) Close() error {
	const flushTimeout = 3 * time.Second
	p.producer.Flush(int(flushTimeout.Milliseconds()))
	p.producer.Close()

	if err := p.serializer.Close(); err != nil {
		return fmt.Errorf("failed to close serializer: %w", err)
	}
	return nil
}
