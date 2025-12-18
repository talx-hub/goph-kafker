package domain

import "time"

const (
	StatusNew = iota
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
	Destination *Pickpoint `json:"destination"`
	Items       []*Item    `json:"items"`
	CreatedAt   time.Time  `json:"created_at"`
	UpdatedAt   time.Time  `json:"updated_at"`
	DeletedAt   time.Time  `json:"deleted_at"`
	OrderId     string     `json:"order_id"`
	Status      int        `json:"status"`
}
