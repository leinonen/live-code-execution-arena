package api

import (
	"encoding/json"
	"log"
	"net/http"
	"sync"

	"github.com/go-chi/chi/v5"
	"github.com/gorilla/websocket"
	amqp "github.com/rabbitmq/amqp091-go"

	"live-code-execution-area/internal/broker"
	"live-code-execution-area/internal/models"
	"live-code-execution-area/internal/store"
)

var upgrader = websocket.Upgrader{
	CheckOrigin: func(r *http.Request) bool { return true },
}

type Hub struct {
	mu    sync.RWMutex
	conns map[string][]*websocket.Conn
}

func NewHub() *Hub {
	return &Hub{
		conns: make(map[string][]*websocket.Conn),
	}
}

func (h *Hub) Register(id string, conn *websocket.Conn) {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.conns[id] = append(h.conns[id], conn)
}

func (h *Hub) Unregister(id string, conn *websocket.Conn) {
	h.mu.Lock()
	defer h.mu.Unlock()
	conns := h.conns[id]
	for i, c := range conns {
		if c == conn {
			h.conns[id] = append(conns[:i], conns[i+1:]...)
			break
		}
	}
	if len(h.conns[id]) == 0 {
		delete(h.conns, id)
	}
}

func (h *Hub) Broadcast(id string, msg interface{}) {
	h.mu.RLock()
	conns := make([]*websocket.Conn, len(h.conns[id]))
	copy(conns, h.conns[id])
	h.mu.RUnlock()

	data, err := json.Marshal(msg)
	if err != nil {
		return
	}

	for _, conn := range conns {
		if err := conn.WriteMessage(websocket.TextMessage, data); err != nil {
			conn.Close()
		}
	}
}

func WSHandler(hub *Hub, s *store.Store) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		id := chi.URLParam(r, "id")

		conn, err := upgrader.Upgrade(w, r, nil)
		if err != nil {
			log.Printf("websocket upgrade failed: %v", err)
			return
		}

		hub.Register(id, conn)
		defer func() {
			hub.Unregister(id, conn)
			conn.Close()
		}()

		// Send current status immediately
		if sub, ok := s.Get(id); ok {
			result := models.ResultMessage{
				ID:         sub.ID,
				Status:     sub.Status,
				Stdout:     sub.Stdout,
				Stderr:     sub.Stderr,
				ExitCode:   sub.ExitCode,
				ExecTimeMs: sub.ExecTimeMs,
			}
			if err := conn.WriteJSON(result); err != nil {
				return
			}
		}

		// Read pump — blocks until client disconnects
		for {
			_, _, err := conn.ReadMessage()
			if err != nil {
				break
			}
		}
	}
}

func StartResultsRouter(hub *Hub, s *store.Store, ch *amqp.Channel) {
	msgs, err := broker.Consume(ch, broker.QueueResults)
	if err != nil {
		log.Fatalf("failed to consume results: %v", err)
	}

	go func() {
		for msg := range msgs {
			var result models.ResultMessage
			if err := json.Unmarshal(msg.Body, &result); err != nil {
				log.Printf("failed to unmarshal result: %v", err)
				msg.Nack(false, false)
				continue
			}

			s.UpdateFromResult(&result)
			hub.Broadcast(result.ID, &result)
			msg.Ack(false)
		}
	}()
}
