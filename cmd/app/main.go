package main

import (
	"context"
	"log/slog"
	"os"
	"os/signal"
	"sync"
	"syscall"

	"github.com/talx-hub/goph-kafker/internal/app/batchconsumer"
	"github.com/talx-hub/goph-kafker/internal/app/eventproducer"
	"github.com/talx-hub/goph-kafker/internal/app/messageconsumer"
	"github.com/talx-hub/goph-kafker/internal/config"
)

func main() {
	log := slog.New(slog.NewJSONHandler(os.Stdout, nil))

	cfg, err := config.New()
	if err != nil {
		log.ErrorContext(
			context.Background(),
			"failed to load config",
			"err", err,
		)
		return
	}

	producerLog := log.With(slog.String("component", "producer"))
	eventProducer, err := eventproducer.NewApp(producerLog, cfg)
	if err != nil {
		log.ErrorContext(context.Background(),
			"failed to create event producer",
			"err", err,
		)
		return
	}
	defer func() {
		if err = eventProducer.Close(); err != nil {
			log.ErrorContext(context.Background(),
				"failed to close app gracefully",
				"err", err)
		}
		log.InfoContext(context.Background(), "app closed")
	}()

	batchLog := log.With(slog.String("component", "batch consumer"))
	batchConsumer, err := batchconsumer.New(batchLog, cfg)
	if err != nil {
		log.ErrorContext(context.Background(),
			"failed to create batch consumer",
			"err", err)
		return
	}
	defer func() {
		if err = batchConsumer.Close(); err != nil {
			log.ErrorContext(context.Background(),
				"failed to close batch consumer gracefully",
				"err", err)
		}
	}()

	singleMessageLog := log.With(slog.String("component", "single message consumer"))
	singleMessageConsumer, err := messageconsumer.New(singleMessageLog, cfg)
	if err != nil {
		log.ErrorContext(context.Background(),
			"failed to create single message consumer",
			"err", err)
		return
	}
	defer func() {
		if err = singleMessageConsumer.Close(); err != nil {
			log.ErrorContext(context.Background(),
				"failed to close single message consumer gracefully",
			)
		}
	}()

	ctx, stop := signal.NotifyContext(context.Background(),
		syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	go func() {
		<-ctx.Done()
		log.InfoContext(ctx, "shutdown signal received, shutting down")
	}()

	wg := &sync.WaitGroup{}
	wg.Add(3)
	go eventProducer.Run(ctx, wg)
	go batchConsumer.Run(ctx, wg)
	go singleMessageConsumer.Run(ctx, wg)

	wg.Wait()
}
