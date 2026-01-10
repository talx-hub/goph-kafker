package inmem

import (
	"context"
	"log/slog"

	"github.com/talx-hub/goph-kafker/internal/domain"
)

type EventPublisher struct {
	log *slog.Logger
}

func New(log *slog.Logger) *EventPublisher {
	return &EventPublisher{log: log}
}

func (p *EventPublisher) Publish(ctx context.Context, event domain.OrderEvent) error {
	p.log.InfoContext(
		ctx,
		"publishing",
		slog.Any("event", event),
	)
	return nil
}

func (p *EventPublisher) Close() error {
	return nil
}
