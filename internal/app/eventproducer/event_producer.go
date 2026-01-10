package eventproducer

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"sync"
	"time"

	"github.com/google/uuid"

	"github.com/talx-hub/goph-kafker/internal/config"
	"github.com/talx-hub/goph-kafker/internal/domain"
	"github.com/talx-hub/goph-kafker/internal/service/orderservice"
	"github.com/talx-hub/goph-kafker/internal/transport/kafka"
)

type service interface {
	CreateOrder(ctx context.Context, order *domain.Order) error
	ChangeStatus(
		ctx context.Context,
		id string,
		oldStatus, newStatus domain.OrderStatus) error
	Close() error
}

type App struct {
	cfg      *config.Config
	log      *slog.Logger
	orderSvc service
}

func NewApp(
	log *slog.Logger,
	cfg *config.Config,
) (app *App, err error) {
	//publisher := inmem.New(log)
	publisher, err := kafka.NewProducer(cfg, log, cfg.Topics[0])
	if err != nil {
		return nil,
			fmt.Errorf("failed to init kafka producer: %w", err)
	}

	return &App{
		cfg:      cfg,
		log:      log,
		orderSvc: orderservice.New(publisher),
	}, nil
}

func (a *App) Close() error {
	if err := a.orderSvc.Close(); err != nil {
		return fmt.Errorf("failed to close order service: %w", err)
	}
	return nil
}

func (a *App) Run(ctx context.Context, mainWg *sync.WaitGroup) {
	defer mainWg.Done()

	ordersGenerator := a.ordersGenerator(ctx)
	wg := &sync.WaitGroup{}

	wg.Add(1)
	go func() {
		defer wg.Done()
		for order := range ordersGenerator {
			err := a.eventPipeline(ctx, order, 3*time.Second, 1.45)
			if err != nil {
				a.log.ErrorContext(ctx, "failed to process order", "err", err)
				time.Sleep(time.Second * 5)
			}
		}
		a.log.InfoContext(ctx, "orders publisher #1 finished")
	}()

	wg.Add(1)
	go func() {
		defer wg.Done()
		for order := range ordersGenerator {
			err := a.eventPipeline(ctx, order, 3*time.Second, 1.2)
			if err != nil {
				a.log.ErrorContext(ctx, "failed to process order", "err", err)
				time.Sleep(time.Second * 5)
			}
		}
		a.log.InfoContext(ctx, "orders publisher #2 finished")
	}()

	wg.Wait()
}

func (a *App) ordersGenerator(ctx context.Context) chan domain.Order {
	orders := make(chan domain.Order)
	go func() {
		defer close(orders)
		for {
			if err := ctx.Err(); err != nil {
				a.log.InfoContext(ctx, "orders generator canceled")
				return
			}

			id := uuid.New().String()
			orders <- domain.Order{
				Destination: &domain.Pickpoint{Name: "ПВЗ #1", Address: "Луна"},
				Items:       []*domain.Item{{ID: 1, Name: "test", Price: 100}},
				OrderId:     id,
			}
		}
	}()

	return orders
}

func (a *App) eventPipeline(ctx context.Context,
	order domain.Order,
	baseTick time.Duration,
	multiplier float32,
) error {
	err := a.orderSvc.CreateOrder(ctx, &order)
	if err != nil {
		return fmt.Errorf("failed to create order: %w", err)
	}
	if err = a.sleepCtx(ctx, baseTick); err != nil {
		if errors.Is(err, context.Canceled) {
			return nil
		}
		return fmt.Errorf("pipeline cancelled: %w", err)
	}

	err = a.orderSvc.ChangeStatus(ctx, order.OrderId, order.Status, domain.StatusProcessing)
	if err != nil {
		return fmt.Errorf("failed to change order status: %w", err)
	}
	if err = a.sleepCtx(ctx, time.Duration(float32(baseTick)/multiplier)); err != nil {
		if errors.Is(err, context.Canceled) {
			return nil
		}
		return fmt.Errorf("pipeline cancelled: %w", err)
	}

	err = a.orderSvc.ChangeStatus(ctx, order.OrderId, domain.StatusProcessing, domain.StatusInTransit)
	if err != nil {
		return fmt.Errorf("failed to change order status: %w", err)
	}
	if err = a.sleepCtx(ctx, time.Duration(float32(baseTick)*multiplier)); err != nil {
		if errors.Is(err, context.Canceled) {
			return nil
		}
		return fmt.Errorf("pipeline cancelled: %w", err)
	}

	err = a.orderSvc.ChangeStatus(ctx, order.OrderId, domain.StatusInTransit, domain.StatusDelivered)
	if err != nil {
		return fmt.Errorf("failed to change order status: %w", err)
	}
	return nil
}

func (a *App) sleepCtx(ctx context.Context, d time.Duration) error {
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-time.After(d):
		return nil
	}
}
