package mapper

import (
	"google.golang.org/protobuf/types/known/timestamppb"

	"github.com/talx-hub/goph-kafker/internal/domain"
	"github.com/talx-hub/goph-kafker/internal/gen/order/v1"
)

func OrderToProto(o *domain.Order) *orderv1.Order {
	pStatus := orderv1.Order_Status(o.Status)
	return &orderv1.Order{
		OrderId:     &o.OrderId,
		Products:    ItemsToProto(o.Items),
		CreatedAt:   timestamppb.New(o.CreatedAt),
		UpdatedAt:   timestamppb.New(o.UpdatedAt),
		DeletedAt:   timestamppb.New(o.DeletedAt),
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
		DeletedAt:   p.GetDeletedAt().AsTime(),
		Destination: PickpointFromProto(p.GetDestination()),
		Status:      int(p.GetStatus()),
	}
}

func ItemsToProto(items []*domain.Item) []*orderv1.Item {
	pbItems := make([]*orderv1.Item, len(items), len(items))
	for i, item := range items {
		pbID := int32(item.ID)
		pbPrice := int32(item.Price)

		pbItems[i] = &orderv1.Item{
			Id:    &pbID,
			Name:  &item.Name,
			Price: &pbPrice,
		}
	}

	return pbItems
}

func ItemsFromProto(items []*orderv1.Item) []*domain.Item {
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

func PickpointToProto(pickpoint *domain.Pickpoint) *orderv1.Pickpoint {
	return &orderv1.Pickpoint{
		Id:      &pickpoint.Id,
		Name:    &pickpoint.Name,
		Address: &pickpoint.Address,
	}
}

func PickpointFromProto(p *orderv1.Pickpoint) *domain.Pickpoint {
	return &domain.Pickpoint{
		Id:      p.GetId(),
		Name:    p.GetName(),
		Address: p.GetAddress(),
	}
}
