package mapper

import (
	"fmt"

	"google.golang.org/protobuf/types/known/timestamppb"

	"github.com/talx-hub/goph-kafker/internal/domain"
	ordercommonv1 "github.com/talx-hub/goph-kafker/internal/gen/v1/common"
	ordereventsv1 "github.com/talx-hub/goph-kafker/internal/gen/v1/event"
)

func ToProtoOrderEvent(e domain.OrderEvent) (*ordereventsv1.OrderEvent, error) {
	switch evt := e.(type) {
	case *domain.OrderCreated:
		return &ordereventsv1.OrderEvent{
			Payload: &ordereventsv1.OrderEvent_Created{
				Created: &ordereventsv1.OrderCreated{
					OrderId:     &evt.ID,
					Items:       ItemsToProto(evt.Items),
					Destination: PickpointToProto(evt.Destination),
					CreatedAt:   timestamppb.New(evt.CreatedAt),
				},
			},
		}, nil

	case *domain.OrderStatusChanged:
		pOldStatus := ordercommonv1.OrderStatus(evt.OldStatus)
		pNewStatus := ordercommonv1.OrderStatus(evt.NewStatus)

		return &ordereventsv1.OrderEvent{
			Payload: &ordereventsv1.OrderEvent_StatusChanged{
				StatusChanged: &ordereventsv1.OrderStatusChanged{
					OrderId:   &evt.ID,
					OldStatus: &pOldStatus,
					NewStatus: &pNewStatus,
					ChangedAt: timestamppb.New(evt.ChangedAt),
				},
			},
		}, nil
	}

	return nil, fmt.Errorf("unknown event type %T", e)
}

func FromProtoOrderEvent(pe *ordereventsv1.OrderEvent) (domain.OrderEvent, error) {
	payload := pe.GetPayload()
	if payload == nil {
		return nil, fmt.Errorf("payload is nil")
	}

	switch evt := payload.(type) {
	case *ordereventsv1.OrderEvent_Created:
		return &domain.OrderCreated{
			ID:          evt.Created.GetOrderId(),
			Items:       ItemsFromProto(evt.Created.GetItems()),
			Destination: PickpointFromProto(evt.Created.GetDestination()),
			CreatedAt:   evt.Created.GetCreatedAt().AsTime(),
		}, nil
	case *ordereventsv1.OrderEvent_StatusChanged:
		dOldStatus := domain.OrderStatus(evt.StatusChanged.GetOldStatus())
		dNewStatus := domain.OrderStatus(evt.StatusChanged.GetNewStatus())

		return domain.OrderStatusChanged{
			ID:        evt.StatusChanged.GetOrderId(),
			OldStatus: dOldStatus,
			NewStatus: dNewStatus,
			ChangedAt: evt.StatusChanged.GetChangedAt().AsTime(),
		}, nil
	default:
		return nil, fmt.Errorf("unknown event type %T", payload)
	}
}
