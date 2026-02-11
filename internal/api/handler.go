package api

import (
	"encoding/json"
	"net/http"
	"strings"
	"time"

	"github.com/go-chi/chi/v5"
	"github.com/google/uuid"
	amqp "github.com/rabbitmq/amqp091-go"

	"live-code-execution-area/internal/broker"
	"live-code-execution-area/internal/models"
	"live-code-execution-area/internal/store"
)

type Handler struct {
	store     *store.Store
	publishCh *amqp.Channel
}

func NewHandler(s *store.Store, ch *amqp.Channel) *Handler {
	return &Handler{
		store:     s,
		publishCh: ch,
	}
}

func (h *Handler) Submit(w http.ResponseWriter, r *http.Request) {
	var req models.SubmitRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		http.Error(w, `{"error":"invalid JSON"}`, http.StatusBadRequest)
		return
	}

	if strings.TrimSpace(req.Username) == "" || strings.TrimSpace(req.Code) == "" {
		http.Error(w, `{"error":"username and code are required"}`, http.StatusBadRequest)
		return
	}

	id := uuid.New().String()
	now := time.Now()

	sub := &models.Submission{
		ID:        id,
		Username:  req.Username,
		Code:      req.Code,
		Status:    models.StatusQueued,
		CreatedAt: now,
		UpdatedAt: now,
	}
	h.store.Save(sub)

	msg := models.SubmissionMessage{
		ID:       id,
		Username: req.Username,
		Code:     req.Code,
	}
	data, _ := json.Marshal(msg)
	if err := broker.Publish(h.publishCh, broker.QueueSubmissions, data); err != nil {
		http.Error(w, `{"error":"failed to queue submission"}`, http.StatusInternalServerError)
		return
	}

	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusCreated)
	json.NewEncoder(w).Encode(models.SubmitResponse{
		ID:     id,
		Status: models.StatusQueued,
	})
}

func (h *Handler) GetSubmission(w http.ResponseWriter, r *http.Request) {
	id := chi.URLParam(r, "id")
	sub, ok := h.store.Get(id)
	if !ok {
		http.Error(w, `{"error":"not found"}`, http.StatusNotFound)
		return
	}

	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(sub)
}

func (h *Handler) Leaderboard(w http.ResponseWriter, r *http.Request) {
	entries := h.store.Leaderboard()
	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(entries)
}
