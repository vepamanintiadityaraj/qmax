// Package api exposes the broker over HTTP and serves the bundled dashboard.
package api

import (
	"embed"
	"encoding/json"
	"errors"
	"io/fs"
	"net/http"
	"strconv"
	"time"

	"qmax/internal/broker"
	"qmax/internal/queue"
)

//go:embed web
var webFS embed.FS

const (
	maxBodyBytes    = 1 << 20 // 1 MiB per request
	maxWait         = 60 * time.Second
	maxBatch        = 100
	maxDequeueBatch = 100
)

// NewHandler returns the full HTTP handler: JSON API under /api plus the
// dashboard at /.
func NewHandler(b *broker.Broker) http.Handler {
	s := &server{b: b}
	mux := http.NewServeMux()

	mux.HandleFunc("GET /api/queues", s.listQueues)
	mux.HandleFunc("POST /api/queues", s.createQueue)
	mux.HandleFunc("GET /api/queues/{name}", s.getQueue)
	mux.HandleFunc("DELETE /api/queues/{name}", s.deleteQueue)
	mux.HandleFunc("POST /api/queues/{name}/messages", s.enqueue)
	mux.HandleFunc("POST /api/queues/{name}/dequeue", s.dequeue)
	mux.HandleFunc("POST /api/queues/{name}/ack", s.ack)
	mux.HandleFunc("POST /api/queues/{name}/nack", s.nack)
	mux.HandleFunc("GET /api/queues/{name}/peek", s.peek)
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
		w.Write([]byte("ok"))
	})

	sub, err := fs.Sub(webFS, "web")
	if err != nil {
		panic(err)
	}
	mux.Handle("GET /", http.FileServerFS(sub))
	return mux
}

type server struct {
	b *broker.Broker
}

func (s *server) listQueues(w http.ResponseWriter, r *http.Request) {
	writeJSON(w, http.StatusOK, map[string]any{"queues": s.b.List()})
}

func (s *server) createQueue(w http.ResponseWriter, r *http.Request) {
	var cfg queue.Config
	if !readJSON(w, r, &cfg) {
		return
	}
	cfg, created, err := s.b.CreateQueue(cfg)
	if err != nil {
		writeErr(w, err)
		return
	}
	status := http.StatusOK
	if created {
		status = http.StatusCreated
	}
	writeJSON(w, status, cfg)
}

func (s *server) getQueue(w http.ResponseWriter, r *http.Request) {
	info, err := s.b.Queue(r.PathValue("name"))
	if err != nil {
		writeErr(w, err)
		return
	}
	writeJSON(w, http.StatusOK, info)
}

func (s *server) deleteQueue(w http.ResponseWriter, r *http.Request) {
	if err := s.b.DeleteQueue(r.PathValue("name")); err != nil {
		writeErr(w, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"deleted": true})
}

type enqueueItem struct {
	Body      json.RawMessage `json:"body"`
	Priority  int64           `json:"priority"`
	DelaySecs float64         `json:"delay_secs"`
}

type enqueueReq struct {
	enqueueItem
	Messages []enqueueItem `json:"messages"`
}

func (s *server) enqueue(w http.ResponseWriter, r *http.Request) {
	var req enqueueReq
	if !readJSON(w, r, &req) {
		return
	}
	items := req.Messages
	if len(items) == 0 {
		if len(req.Body) == 0 {
			badRequest(w, "body is required (or provide a messages array)")
			return
		}
		items = []enqueueItem{req.enqueueItem}
	}
	if len(items) > maxBatch {
		badRequest(w, "at most "+strconv.Itoa(maxBatch)+" messages per request")
		return
	}
	name := r.PathValue("name")
	ids := make([]uint64, 0, len(items))
	for _, it := range items {
		if len(it.Body) == 0 {
			badRequest(w, "every message needs a body")
			return
		}
		m, err := s.b.Enqueue(name, it.Body, it.Priority, time.Duration(it.DelaySecs*float64(time.Second)))
		if err != nil {
			writeErr(w, err)
			return
		}
		ids = append(ids, m.ID)
	}
	writeJSON(w, http.StatusCreated, map[string]any{"id": ids[0], "ids": ids})
}

type dequeueReq struct {
	MaxMessages           int     `json:"max_messages"`
	WaitSecs              float64 `json:"wait_secs"`
	VisibilityTimeoutSecs float64 `json:"visibility_timeout_secs"`
}

func (s *server) dequeue(w http.ResponseWriter, r *http.Request) {
	var req dequeueReq
	if !readJSON(w, r, &req) {
		return
	}
	if req.MaxMessages <= 0 {
		req.MaxMessages = 1
	}
	if req.MaxMessages > maxDequeueBatch {
		req.MaxMessages = maxDequeueBatch
	}
	wait := time.Duration(req.WaitSecs * float64(time.Second))
	if wait > maxWait {
		wait = maxWait
	}
	vis := time.Duration(req.VisibilityTimeoutSecs * float64(time.Second))
	ds, err := s.b.Dequeue(r.Context(), r.PathValue("name"), req.MaxMessages, wait, vis)
	if err != nil {
		if errors.Is(err, r.Context().Err()) {
			return // client went away
		}
		writeErr(w, err)
		return
	}
	if ds == nil {
		ds = []queue.Delivery{}
	}
	writeJSON(w, http.StatusOK, map[string]any{"messages": ds})
}

type ackReq struct {
	ID         uint64  `json:"id"`
	LeaseToken string  `json:"lease_token"`
	DelaySecs  float64 `json:"delay_secs"` // nack only
}

func (s *server) ack(w http.ResponseWriter, r *http.Request) {
	var req ackReq
	if !readJSON(w, r, &req) {
		return
	}
	if err := s.b.Ack(r.PathValue("name"), req.ID, req.LeaseToken); err != nil {
		writeErr(w, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"acked": req.ID})
}

func (s *server) nack(w http.ResponseWriter, r *http.Request) {
	var req ackReq
	if !readJSON(w, r, &req) {
		return
	}
	delay := time.Duration(req.DelaySecs * float64(time.Second))
	if err := s.b.Nack(r.PathValue("name"), req.ID, req.LeaseToken, delay); err != nil {
		writeErr(w, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"nacked": req.ID})
}

func (s *server) peek(w http.ResponseWriter, r *http.Request) {
	limit := 10
	if v := r.URL.Query().Get("limit"); v != "" {
		n, err := strconv.Atoi(v)
		if err != nil || n < 1 || n > 1000 {
			badRequest(w, "limit must be an integer between 1 and 1000")
			return
		}
		limit = n
	}
	msgs, err := s.b.Peek(r.PathValue("name"), limit)
	if err != nil {
		writeErr(w, err)
		return
	}
	if msgs == nil {
		msgs = []queue.Message{}
	}
	writeJSON(w, http.StatusOK, map[string]any{"messages": msgs})
}

func readJSON(w http.ResponseWriter, r *http.Request, dst any) bool {
	r.Body = http.MaxBytesReader(w, r.Body, maxBodyBytes)
	dec := json.NewDecoder(r.Body)
	if err := dec.Decode(dst); err != nil {
		badRequest(w, "invalid JSON: "+err.Error())
		return false
	}
	return true
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	json.NewEncoder(w).Encode(v)
}

func badRequest(w http.ResponseWriter, msg string) {
	writeJSON(w, http.StatusBadRequest, map[string]string{"error": msg})
}

func writeErr(w http.ResponseWriter, err error) {
	status := http.StatusInternalServerError
	switch {
	case errors.Is(err, broker.ErrQueueNotFound):
		status = http.StatusNotFound
	case errors.Is(err, broker.ErrQueueExists):
		status = http.StatusConflict
	case errors.Is(err, queue.ErrNotFound):
		status = http.StatusNotFound
	case errors.Is(err, queue.ErrBadToken):
		status = http.StatusConflict
	case errors.Is(err, queue.ErrInvalidConfig):
		status = http.StatusBadRequest
	}
	writeJSON(w, status, map[string]string{"error": err.Error()})
}
