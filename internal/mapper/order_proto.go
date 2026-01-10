package mapper

import (
	"google.golang.org/protobuf/types/known/timestamppb"

	"github.com/talx-hub/goph-kafker/internal/domain"
	ordercommonv1 "github.com/talx-hub/goph-kafker/internal/gen/v1/common"
	orderv1 "github.com/talx-hub/goph-kafker/internal/gen/v1/order"
)

func OrderToProto(o *domain.Order) *orderv1.Order {
	pStatus := ordercommonv1.OrderStatus(o.Status)
	return &orderv1.Order{
		OrderId:     &o.OrderId,
		Products:    ItemsToProto(o.Items),
		CreatedAt:   timestamppb.New(o.CreatedAt),
		UpdatedAt:   timestamppb.New(o.UpdatedAt),
		Destination: PickpointToProto(o.Destination),
		Status:      &pStatus,
	}
}

func OrderFromProto(p *orderv1.Order) *domain.Order {
	return &domain.Order{
		OrderId:     p.GetOrderId(),
		Items:       ItemsFromProto(p.GetProducts()),
		CreatedAt:   p.GetCreatedAt().AsTime(),
		UpdatedAt:   p.GetUpdatedAt().AsTime(),
		Destination: PickpointFromProto(p.GetDestination()),
		Status:      domain.OrderStatus(p.GetStatus()),
	}
}

func ItemsToProto(items []*domain.Item) []*ordercommonv1.Item {
	pbItems := make([]*ordercommonv1.Item, len(items), len(items))
	for i, item := range items {
		pbID := int32(item.ID)
		pbPrice := int32(item.Price)

		pbItems[i] = &ordercommonv1.Item{
			Id:    &pbID,
			Name:  &item.Name,
			Price: &pbPrice,
		}
	}

	return pbItems
}

func ItemsFromProto(items []*ordercommonv1.Item) []*domain.Item {
	domainItems := make([]*domain.Item, len(items), len(items))
	for i, item := range items {
		domainItems[i] = &domain.Item{
			ID:    int(item.GetId()),
			Name:  item.GetName(),
			Price: int(item.GetPrice()),
		}
	}

	return domainItems
}

func PickpointToProto(pickpoint *domain.Pickpoint) *ordercommonv1.Pickpoint {
	return &ordercommonv1.Pickpoint{
		Id:      &pickpoint.Id,
		Name:    &pickpoint.Name,
		Address: &pickpoint.Address,
	}
}

func PickpointFromProto(p *ordercommonv1.Pickpoint) *domain.Pickpoint {
	return &domain.Pickpoint{
		Id:      p.GetId(),
		Name:    p.GetName(),
		Address: p.GetAddress(),
	}
}
