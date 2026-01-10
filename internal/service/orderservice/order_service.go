package orderservice

import (
	"context"
	"fmt"
	"time"

	"github.com/talx-hub/goph-kafker/internal/domain"
)

type eventPublisher interface {
	Publish(ctx context.Context, event domain.OrderEvent) error
	Close() error
}

type OrderService struct {
	publisher eventPublisher
}

func New(publisher eventPublisher) *OrderService {
	return &OrderService{
		publisher: publisher,
	}
}

func (s *OrderService) CreateOrder(ctx context.Context, order *domain.Order) error {
	event := &domain.OrderCreated{
		ID:          order.OrderId,
		Items:       order.Items,
		Destination: order.Destination,
		CreatedAt:   time.Now().UTC(),
	}

	if err := s.publisher.Publish(ctx, event); err != nil {
		return fmt.Errorf("failed to publish event: %w", err)
	}
	return nil
}

func (s *OrderService) ChangeStatus(
	ctx context.Context,
	id string,
	oldStatus domain.OrderStatus,
	newStatus domain.OrderStatus,
) error {
	event := &domain.OrderStatusChanged{
		ID:        id,
		OldStatus: oldStatus,
		NewStatus: newStatus,
		ChangedAt: time.Now().UTC(),
	}

	if err := s.publisher.Publish(ctx, event); err != nil {
		return fmt.Errorf("failed to publish event: %w", err)
	}
	return nil
}

func (s *OrderService) Close() error {
	if err := s.publisher.Close(); err != nil {
		return fmt.Errorf("failed to close publisher: %w", err)
	}
	return nil
}
