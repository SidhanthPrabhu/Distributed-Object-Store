package main

import (
	"context"
	"flag"
	"log"
	"os"
	"os/signal"
	"syscall"

	"course-distributed-object-store/internal/common"
	"course-distributed-object-store/internal/controller"
)

func main() {
	addr := flag.String("addr", common.ListenAddress(), "HTTP listen address")
	flag.Parse()

	cfg, err := common.ControllerConfigFromEnv()
	if err != nil {
		log.Fatalf("controller configuration error: %v", err)
	}

	app := controller.NewApp(cfg)
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	if err := app.Start(ctx); err != nil {
		log.Fatalf("controller startup failed: %v", err)
	}

	serveErr := common.ServeHTTP(ctx, *addr, app.Handler())
	if err := app.Close(); err != nil {
		log.Printf("controller close error: %v", err)
	}
	if serveErr != nil {
		log.Fatalf("controller server error: %v", serveErr)
	}
}
