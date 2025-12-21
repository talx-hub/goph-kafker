package domain

import (
	"log/slog"
	"time"
)

type OrderEvent interface {
	EventName() string
	OrderID() string
	OccurredAt() time.Time
}

type OrderCreated struct {
	ID          string
	Items       []*Item
	Destination *Pickpoint
	CreatedAt   time.Time
}

func (e OrderCreated) EventName() string {
	return "order_created"
}

func (e OrderCreated) OrderID() string {
	return e.ID
}

func (e OrderCreated) OccurredAt() time.Time {
	return e.CreatedAt
}

func (e OrderCreated) LogValue() slog.Value {
	return slog.GroupValue(
		slog.String("type", e.EventName()),
		slog.String("id", e.ID),
		slog.Any("items", e.Items),
		slog.Time("created_at", e.CreatedAt),
	)
}

type OrderStatusChanged struct {
	ID        string
	OldStatus OrderStatus
	NewStatus OrderStatus
	ChangedAt time.Time
}

func (e OrderStatusChanged) EventName() string {
	return "order_status_changed"
}

func (e OrderStatusChanged) OrderID() string {
	return e.ID
}

func (e OrderStatusChanged) OccurredAt() time.Time {
	return e.ChangedAt
}

func (e OrderStatusChanged) LogValue() slog.Value {
	return slog.GroupValue(
		slog.String("type", e.EventName()),
		slog.String("id", e.ID),
		slog.String("old_status", e.OldStatus.String()),
		slog.String("new_status", e.NewStatus.String()),
		slog.Time("changed_at", e.ChangedAt),
	)
}
