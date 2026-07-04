package api

import (
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"strconv"
	"time"

	"github.com/himanshudixit2002/self-healing-distributed-cache/internal/cache"
	"github.com/himanshudixit2002/self-healing-distributed-cache/internal/gossip"
	"github.com/himanshudixit2002/self-healing-distributed-cache/internal/healing"
	"github.com/himanshudixit2002/self-healing-distributed-cache/internal/metrics"
	"github.com/himanshudixit2002/self-healing-distributed-cache/internal/replication"
)

// Server exposes public cache APIs and internal replication endpoints.
type Server struct {
	store      *cache.Store
	replicator *replication.Replicator
	cluster    *gossip.Cluster
	healer     *healing.Healer
	metrics    *metrics.Registry
	defaultTTL time.Duration
}

func NewServer(store *cache.Store, rep *replication.Replicator, cluster *gossip.Cluster, healer *healing.Healer, m *metrics.Registry, defaultTTL time.Duration) *Server {
	return &Server{
		store:      store,
		replicator: rep,
		cluster:    cluster,
		healer:     healer,
		metrics:    m,
		defaultTTL: defaultTTL,
	}
}

func (s *Server) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /health", s.handleHealth)
	mux.HandleFunc("GET /v1/cache/{key}", s.handleGet)
	mux.HandleFunc("PUT /v1/cache/{key}", s.handlePut)
	mux.HandleFunc("DELETE /v1/cache/{key}", s.handleDelete)
	mux.HandleFunc("GET /v1/cluster", s.handleCluster)
	mux.HandleFunc("GET /v1/healing/events", s.handleHealEvents)
	mux.HandleFunc("PUT /internal/replicate", s.handleInternalPut)
	mux.HandleFunc("GET /internal/replicate/{key}", s.handleInternalGet)
	mux.HandleFunc("DELETE /internal/replicate/{key}", s.handleInternalDelete)
	return mux
}

func (s *Server) handleHealth(w http.ResponseWriter, r *http.Request) {
	items, bytes := s.store.Stats()
	s.metrics.SetStore(items, bytes)
	s.metrics.SetNodes(s.cluster.AliveCount())
	writeJSON(w, http.StatusOK, map[string]any{
		"status": "ok",
		"nodes":  s.cluster.AliveCount(),
		"items":  items,
		"bytes":  bytes,
	})
}

func (s *Server) handleGet(w http.ResponseWriter, r *http.Request) {
	key := r.PathValue("key")
	entry, err := s.replicator.Get(r.Context(), key)
	if err != nil {
		s.metrics.Miss()
		http.Error(w, err.Error(), http.StatusNotFound)
		return
	}
	s.metrics.Hit()
	writeJSON(w, http.StatusOK, entry)
}

func (s *Server) handlePut(w http.ResponseWriter, r *http.Request) {
	key := r.PathValue("key")
	body, err := io.ReadAll(io.LimitReader(r.Body, 1<<20))
	if err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	ttl := s.defaultTTL
	if raw := r.URL.Query().Get("ttl"); raw != "" {
		if sec, err := strconv.Atoi(raw); err == nil {
			ttl = time.Duration(sec) * time.Second
		}
	}
	entry, err := s.replicator.Put(r.Context(), key, body, ttl)
	if err != nil {
		http.Error(w, err.Error(), http.StatusServiceUnavailable)
		return
	}
	s.metrics.WriteOK()
	writeJSON(w, http.StatusCreated, entry)
}

func (s *Server) handleDelete(w http.ResponseWriter, r *http.Request) {
	key := r.PathValue("key")
	if err := s.replicator.Delete(r.Context(), key); err != nil {
		http.Error(w, err.Error(), http.StatusServiceUnavailable)
		return
	}
	s.metrics.DeleteOK()
	w.WriteHeader(http.StatusNoContent)
}

func (s *Server) handleCluster(w http.ResponseWriter, r *http.Request) {
	writeJSON(w, http.StatusOK, map[string]any{
		"members": s.cluster.Members(),
	})
}

func (s *Server) handleHealEvents(w http.ResponseWriter, r *http.Request) {
	ctx, cancel := context.WithTimeout(r.Context(), 30*time.Second)
	defer cancel()

	flusher, ok := w.(http.Flusher)
	if !ok {
		http.Error(w, "streaming unsupported", http.StatusInternalServerError)
		return
	}
	w.Header().Set("Content-Type", "text/event-stream")
	w.Header().Set("Cache-Control", "no-cache")

	for {
		select {
		case <-ctx.Done():
			return
		case ev := <-s.healer.Events():
			s.metrics.HealEvent()
			payload, _ := json.Marshal(ev)
			_, _ = w.Write([]byte("data: "))
			_, _ = w.Write(payload)
			_, _ = w.Write([]byte("\n\n"))
			flusher.Flush()
		}
	}
}

func (s *Server) handleInternalPut(w http.ResponseWriter, r *http.Request) {
	var req struct {
		Key   string `json:"key"`
		Value []byte `json:"value"`
		TTL   int64  `json:"ttl_seconds"`
	}
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	entry, err := s.store.Set(req.Key, req.Value, time.Duration(req.TTL)*time.Second)
	if err != nil {
		http.Error(w, err.Error(), http.StatusInsufficientStorage)
		return
	}
	writeJSON(w, http.StatusOK, entry)
}

func (s *Server) handleInternalGet(w http.ResponseWriter, r *http.Request) {
	key := r.PathValue("key")
	entry, ok := s.store.Get(key)
	if !ok {
		http.NotFound(w, r)
		return
	}
	writeJSON(w, http.StatusOK, entry)
}

func (s *Server) handleInternalDelete(w http.ResponseWriter, r *http.Request) {
	key := r.PathValue("key")
	if !s.store.Delete(key) {
		http.NotFound(w, r)
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	if err := json.NewEncoder(w).Encode(v); err != nil {
		slog.Error("encode response", "err", err)
	}
}
