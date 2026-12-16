package dispatch

import (
	"sync"

	"printforge/orchestrator/internal/domain"
)

type Hub struct {
	mu   sync.Mutex
	subs map[string]chan domain.Job
}

func NewHub() *Hub {
	return &Hub{subs: make(map[string]chan domain.Job)}
}

func (h *Hub) Subscribe(nodeID string) <-chan domain.Job {
	h.mu.Lock()
	defer h.mu.Unlock()
	if existing, ok := h.subs[nodeID]; ok {
		close(existing)
	}
	ch := make(chan domain.Job, 256)
	h.subs[nodeID] = ch
	return ch
}

func (h *Hub) Unsubscribe(nodeID string) {
	h.mu.Lock()
	defer h.mu.Unlock()
	if ch, ok := h.subs[nodeID]; ok {
		close(ch)
		delete(h.subs, nodeID)
	}
}

func (h *Hub) IsConnected(nodeID string) bool {
	h.mu.Lock()
	defer h.mu.Unlock()
	_, ok := h.subs[nodeID]
	return ok
}

func (h *Hub) Publish(job domain.Job) bool {
	if job.NodeID == nil {
		return false
	}
	h.mu.Lock()
	ch, ok := h.subs[*job.NodeID]
	h.mu.Unlock()
	if !ok {
		return false
	}
	select {
	case ch <- job:
		return true
	default:
		return false
	}
}
