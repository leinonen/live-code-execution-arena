package main

import (
	"context"
	"log"
	"net/http"
	"os/signal"
	"syscall"
	"time"

	"github.com/go-chi/chi/v5"
	"github.com/go-chi/chi/v5/middleware"

	"live-code-execution-area/configs"
	"live-code-execution-area/internal/api"
	"live-code-execution-area/internal/broker"
	"live-code-execution-area/internal/store"
)

func main() {
	cfg := configs.Load()

	conn, err := broker.Connect(cfg.RabbitMQURL)
	if err != nil {
		log.Fatalf("failed to connect to RabbitMQ: %v", err)
	}
	defer conn.Close()

	// Channel for publishing submissions
	publishCh, err := conn.Channel()
	if err != nil {
		log.Fatalf("failed to open publish channel: %v", err)
	}
	defer publishCh.Close()

	if err := broker.DeclareQueues(publishCh); err != nil {
		log.Fatalf("failed to declare queues: %v", err)
	}

	// Channel for consuming results
	consumeCh, err := conn.Channel()
	if err != nil {
		log.Fatalf("failed to open consume channel: %v", err)
	}
	defer consumeCh.Close()

	s := store.New()
	hub := api.NewHub()
	handler := api.NewHandler(s, publishCh)

	api.StartResultsRouter(hub, s, consumeCh)

	r := chi.NewRouter()
	r.Use(middleware.Logger)
	r.Use(middleware.Recoverer)
	r.Use(corsMiddleware)

	r.Post("/submit", handler.Submit)
	r.Get("/submissions/{id}", handler.GetSubmission)
	r.Get("/leaderboard", handler.Leaderboard)
	r.Get("/ws/{id}", api.WSHandler(hub, s))

	srv := &http.Server{
		Addr:    cfg.ServerAddr,
		Handler: r,
	}

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	go func() {
		log.Printf("server listening on %s", cfg.ServerAddr)
		if err := srv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			log.Fatalf("server error: %v", err)
		}
	}()

	<-ctx.Done()
	log.Println("shutting down server...")

	shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := srv.Shutdown(shutdownCtx); err != nil {
		log.Fatalf("server shutdown error: %v", err)
	}
	log.Println("server stopped")
}

func corsMiddleware(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Access-Control-Allow-Origin", "*")
		w.Header().Set("Access-Control-Allow-Methods", "GET, POST, OPTIONS")
		w.Header().Set("Access-Control-Allow-Headers", "Content-Type")
		if r.Method == http.MethodOptions {
			w.WriteHeader(http.StatusOK)
			return
		}
		next.ServeHTTP(w, r)
	})
}
