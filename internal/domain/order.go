package domain

import (
	"time"
)

type OrderStatus int

const (
	StatusNew OrderStatus = iota
	StatusProcessing
	StatusInTransit
	StatusDelivered
)

type Item struct {
	Name  string `json:"name"`
	Price int    `json:"price"`
	ID    int    `json:"id"`
}

type Pickpoint struct {
	Id      int32  `json:"id"`
	Name    string `json:"name"`
	Address string `json:"address"`
}

type Order struct {
	Destination *Pickpoint  `json:"destination"`
	Items       []*Item     `json:"items"`
	CreatedAt   time.Time   `json:"created_at"`
	UpdatedAt   time.Time   `json:"updated_at"`
	OrderId     string      `json:"order_id"`
	Status      OrderStatus `json:"status"`
}

func (o *Order) Apply(e OrderEvent) {
	switch evt := e.(type) {
	case *OrderCreated:
		o.OrderId = evt.OrderID()
		o.Status = StatusNew
		o.CreatedAt = evt.OccurredAt()
		o.UpdatedAt = evt.OccurredAt()
	case *OrderStatusChanged:
		o.UpdatedAt = evt.OccurredAt()
		o.Status = evt.NewStatus
	}
}

func (st OrderStatus) String() string {
	names := [...]string{
		"NEW",
		"PROCESSING",
		"IN_TRANSIT",
		"DELIVERED",
	}
	if st < 0 || int(st) >= len(names) {
		return "UNKNOWN"
	}
	return names[st]
}
