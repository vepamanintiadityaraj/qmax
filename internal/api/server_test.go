package api

import (
	"bytes"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"qmax/internal/broker"
)

func testServer(t *testing.T) *httptest.Server {
	t.Helper()
	b, err := broker.Open(broker.Options{Dir: t.TempDir(), TickInterval: 10 * time.Millisecond})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { b.Close() })
	ts := httptest.NewServer(NewHandler(b))
	t.Cleanup(ts.Close)
	return ts
}

func call(t *testing.T, method, url string, in any, out any) int {
	t.Helper()
	var body bytes.Buffer
	if in != nil {
		if err := json.NewEncoder(&body).Encode(in); err != nil {
			t.Fatal(err)
		}
	}
	req, err := http.NewRequest(method, url, &body)
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("Content-Type", "application/json")
	res, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer res.Body.Close()
	if out != nil {
		if err := json.NewDecoder(res.Body).Decode(out); err != nil {
			t.Fatalf("%s %s: decode: %v", method, url, err)
		}
	}
	return res.StatusCode
}

func TestHTTPFlow(t *testing.T) {
	ts := testServer(t)

	// Create a priority LIFO queue.
	if code := call(t, "POST", ts.URL+"/api/queues", map[string]any{
		"name": "jobs", "ordering": "lifo", "visibility_timeout_secs": 30,
	}, nil); code != http.StatusCreated {
		t.Fatalf("create: %d", code)
	}
	// Idempotent re-create.
	if code := call(t, "POST", ts.URL+"/api/queues", map[string]any{
		"name": "jobs", "ordering": "lifo", "visibility_timeout_secs": 30,
	}, nil); code != http.StatusOK {
		t.Fatalf("idempotent create: %d", code)
	}
	// Conflicting config is rejected.
	if code := call(t, "POST", ts.URL+"/api/queues", map[string]any{
		"name": "jobs", "ordering": "fifo",
	}, nil); code != http.StatusConflict {
		t.Fatalf("conflicting create: %d", code)
	}

	// Enqueue three messages: two normal, one high priority.
	for i, prio := range []int{0, 0, 9} {
		code := call(t, "POST", ts.URL+"/api/queues/jobs/messages", map[string]any{
			"body": map[string]any{"n": i}, "priority": prio,
		}, nil)
		if code != http.StatusCreated {
			t.Fatalf("enqueue %d: %d", i, code)
		}
	}

	// Dequeue all three: priority 9 first, then LIFO among the rest.
	var deq struct {
		Messages []struct {
			Message struct {
				ID   uint64          `json:"id"`
				Body json.RawMessage `json:"body"`
			} `json:"message"`
			LeaseToken string `json:"lease_token"`
		} `json:"messages"`
	}
	if code := call(t, "POST", ts.URL+"/api/queues/jobs/dequeue",
		map[string]any{"max_messages": 3}, &deq); code != http.StatusOK {
		t.Fatalf("dequeue: %d", code)
	}
	if len(deq.Messages) != 3 {
		t.Fatalf("got %d messages", len(deq.Messages))
	}
	var order []int
	for _, d := range deq.Messages {
		var b struct {
			N int `json:"n"`
		}
		json.Unmarshal(d.Message.Body, &b)
		order = append(order, b.N)
	}
	if fmt.Sprint(order) != "[2 1 0]" {
		t.Fatalf("priority-LIFO order wrong: %v", order)
	}

	// Ack with a bad token fails; with the right token succeeds.
	first := deq.Messages[0]
	if code := call(t, "POST", ts.URL+"/api/queues/jobs/ack",
		map[string]any{"id": first.Message.ID, "lease_token": "bogus"}, nil); code != http.StatusConflict {
		t.Fatalf("bad token ack: %d", code)
	}
	for _, d := range deq.Messages {
		if code := call(t, "POST", ts.URL+"/api/queues/jobs/ack",
			map[string]any{"id": d.Message.ID, "lease_token": d.LeaseToken}, nil); code != http.StatusOK {
			t.Fatalf("ack: %d", code)
		}
	}

	// Stats reflect the drained queue.
	var info struct {
		Stats struct {
			Ready      int    `json:"ready"`
			InFlight   int    `json:"in_flight"`
			TotalAcked uint64 `json:"total_acked"`
		} `json:"stats"`
	}
	if code := call(t, "GET", ts.URL+"/api/queues/jobs", nil, &info); code != http.StatusOK {
		t.Fatalf("get queue: %d", code)
	}
	if info.Stats.Ready != 0 || info.Stats.InFlight != 0 || info.Stats.TotalAcked != 3 {
		t.Fatalf("stats: %+v", info.Stats)
	}

	// Unknown queue -> 404.
	if code := call(t, "POST", ts.URL+"/api/queues/nope/dequeue", map[string]any{}, nil); code != http.StatusNotFound {
		t.Fatalf("missing queue: %d", code)
	}

	// Invalid configs -> 400.
	if code := call(t, "POST", ts.URL+"/api/queues", map[string]any{
		"name": "bad name!",
	}, nil); code != http.StatusBadRequest {
		t.Fatalf("invalid name: %d", code)
	}
	if code := call(t, "POST", ts.URL+"/api/queues", map[string]any{
		"name": "ok", "ordering": "random",
	}, nil); code != http.StatusBadRequest {
		t.Fatalf("invalid ordering: %d", code)
	}
}

func TestNackPeekListDelete(t *testing.T) {
	ts := testServer(t)
	if code := call(t, "POST", ts.URL+"/api/queues", map[string]any{"name": "w"}, nil); code != http.StatusCreated {
		t.Fatalf("create: %d", code)
	}
	if code := call(t, "POST", ts.URL+"/api/queues/w/messages", map[string]any{
		"messages": []map[string]any{
			{"body": map[string]any{"n": 1}, "priority": 1},
			{"body": map[string]any{"n": 2}, "priority": 9},
		},
	}, nil); code != http.StatusCreated {
		t.Fatalf("batch enqueue: %d", code)
	}

	// Peek shows delivery order without leasing.
	var peek struct {
		Messages []struct {
			Priority int64 `json:"priority"`
		} `json:"messages"`
	}
	if code := call(t, "GET", ts.URL+"/api/queues/w/peek?limit=5", nil, &peek); code != http.StatusOK {
		t.Fatalf("peek: %d", code)
	}
	if len(peek.Messages) != 2 || peek.Messages[0].Priority != 9 {
		t.Fatalf("peek order wrong: %+v", peek.Messages)
	}

	// List contains the queue.
	var list struct {
		Queues []struct {
			Config struct {
				Name string `json:"name"`
			} `json:"config"`
		} `json:"queues"`
	}
	if code := call(t, "GET", ts.URL+"/api/queues", nil, &list); code != http.StatusOK || len(list.Queues) != 1 {
		t.Fatalf("list: %d %+v", len(list.Queues), list)
	}

	// Dequeue, nack, and observe redelivery with an incremented count.
	var deq struct {
		Messages []struct {
			Message struct {
				ID            uint64 `json:"id"`
				DeliveryCount int    `json:"delivery_count"`
			} `json:"message"`
			LeaseToken string `json:"lease_token"`
		} `json:"messages"`
	}
	if code := call(t, "POST", ts.URL+"/api/queues/w/dequeue", map[string]any{}, &deq); code != http.StatusOK || len(deq.Messages) != 1 {
		t.Fatalf("dequeue: %d", code)
	}
	first := deq.Messages[0]
	if code := call(t, "POST", ts.URL+"/api/queues/w/nack",
		map[string]any{"id": first.Message.ID, "lease_token": first.LeaseToken}, nil); code != http.StatusOK {
		t.Fatalf("nack: %d", code)
	}
	if code := call(t, "POST", ts.URL+"/api/queues/w/dequeue", map[string]any{"wait_secs": 2}, &deq); code != http.StatusOK {
		t.Fatalf("re-dequeue: %d", code)
	}
	if len(deq.Messages) != 1 || deq.Messages[0].Message.ID != first.Message.ID || deq.Messages[0].Message.DeliveryCount != 2 {
		t.Fatalf("nacked message not redelivered correctly: %+v", deq.Messages)
	}

	// Delete the queue; it is gone.
	if code := call(t, "DELETE", ts.URL+"/api/queues/w", nil, nil); code != http.StatusOK {
		t.Fatalf("delete: %d", code)
	}
	if code := call(t, "GET", ts.URL+"/api/queues/w", nil, nil); code != http.StatusNotFound {
		t.Fatalf("get after delete: %d", code)
	}
}

func TestDashboardServed(t *testing.T) {
	ts := testServer(t)
	res, err := http.Get(ts.URL + "/")
	if err != nil {
		t.Fatal(err)
	}
	defer res.Body.Close()
	if res.StatusCode != http.StatusOK {
		t.Fatalf("dashboard: %d", res.StatusCode)
	}
}
