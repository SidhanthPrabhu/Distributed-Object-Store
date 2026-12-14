package main

import (
	"context"
	"flag"
	"log"
	"os/signal"
	"syscall"

	"course-distributed-object-store/internal/common"
	"course-distributed-object-store/internal/worker"
)

func main() {
	addr := flag.String("addr", common.ListenAddress(), "HTTP listen address")
	flag.Parse()

	cfg, err := worker.WorkerConfigFromEnv()
	if err != nil {
		log.Fatalf("invalid worker configuration: %v", err)
	}
	app, err := worker.NewApp(cfg)
	if err != nil {
		log.Fatalf("failed to initialize worker: %v", err)
	}

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	app.Start(ctx)

	serveErr := common.ServeHTTP(ctx, *addr, app.Handler())
	if err := app.Close(); err != nil {
		log.Printf("worker close error: %v", err)
	}
	if serveErr != nil {
		log.Fatalf("worker server failed: %v", serveErr)
	}
}
