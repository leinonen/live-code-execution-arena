package main

import (
	"context"
	"log"
	"os/signal"
	"sync"
	"syscall"

	"live-code-execution-area/configs"
	"live-code-execution-area/internal/broker"
	"live-code-execution-area/internal/sandbox"
	"live-code-execution-area/internal/worker"
)

func main() {
	cfg := configs.Load()

	conn, err := broker.Connect(cfg.RabbitMQURL)
	if err != nil {
		log.Fatalf("failed to connect to RabbitMQ: %v", err)
	}
	defer conn.Close()

	sb, err := sandbox.NewSandbox(cfg.DockerImage, cfg.ExecTimeout, cfg.MemoryLimit, cfg.CPUQuota)
	if err != nil {
		log.Fatalf("failed to create sandbox: %v", err)
	}

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	var wg sync.WaitGroup
	for i := 0; i < cfg.WorkerCount; i++ {
		w := worker.New(i, sb, conn)
		wg.Add(1)
		go func() {
			defer wg.Done()
			if err := w.Run(ctx); err != nil {
				log.Printf("worker %d error: %v", i, err)
			}
		}()
	}

	log.Printf("started %d workers", cfg.WorkerCount)
	<-ctx.Done()
	log.Println("shutting down workers...")
	wg.Wait()
	log.Println("all workers stopped")
}
