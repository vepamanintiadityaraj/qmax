// Command demo is a small job-processing system built on the QMax HTTP API.
// It exercises every queue feature and narrates what it does; watch the live
// dashboard at the server address while it runs.
//
//   - "orders":  priority FIFO queue with max_deliveries=3 (dead-letters to
//     orders.dlq). Producers enqueue normal/express/critical orders, some
//     scheduled with a delay. Workers occasionally fail (nack), and a rare
//     "poison" order fails every time until it lands in the DLQ.
//   - "alerts":  LIFO queue — the newest alert is always handled first.
package main

import (
	"bytes"
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"log"
	"math/rand"
	"net/http"
	"os"
	"os/signal"
	"sync"
	"syscall"
	"time"
)

type client struct {
	base string
	http *http.Client
}

func (c *client) do(method, path string, in, out any) error {
	var body bytes.Buffer
	if in != nil {
		if err := json.NewEncoder(&body).Encode(in); err != nil {
			return err
		}
	}
	req, err := http.NewRequest(method, c.base+path, &body)
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json")
	res, err := c.http.Do(req)
	if err != nil {
		return err
	}
	defer res.Body.Close()
	if res.StatusCode >= 400 {
		var e struct {
			Error string `json:"error"`
		}
		json.NewDecoder(res.Body).Decode(&e)
		return fmt.Errorf("%s %s: %s (%s)", method, path, res.Status, e.Error)
	}
	if out != nil {
		return json.NewDecoder(res.Body).Decode(out)
	}
	return nil
}

type message struct {
	ID            uint64          `json:"id"`
	Priority      int64           `json:"priority"`
	Body          json.RawMessage `json:"body"`
	DeliveryCount int             `json:"delivery_count"`
}

type delivery struct {
	Message    message `json:"message"`
	LeaseToken string  `json:"lease_token"`
}

type orderBody struct {
	OrderID int    `json:"order_id"`
	Tier    string `json:"tier"`
	Poison  bool   `json:"poison,omitempty"`
}

func main() {
	server := flag.String("server", "http://localhost:8080", "qmax server URL")
	workers := flag.Int("workers", 4, "number of order workers")
	flag.Parse()

	c := &client{base: *server, http: &http.Client{Timeout: 30 * time.Second}}

	// Create the queues (idempotent).
	for _, cfg := range []map[string]any{
		{"name": "orders", "ordering": "fifo", "visibility_timeout_secs": 10, "max_deliveries": 3},
		{"name": "alerts", "ordering": "lifo", "visibility_timeout_secs": 10},
	} {
		if err := c.do("POST", "/api/queues", cfg, nil); err != nil {
			log.Fatalf("demo: creating queue: %v", err)
		}
		log.Printf("demo: queue %q ready (%s)", cfg["name"], cfg["ordering"])
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	var wg sync.WaitGroup

	// Order producer: weighted priorities, occasional delays, rare poison.
	wg.Add(1)
	go func() {
		defer wg.Done()
		n := 0
		for ctx.Err() == nil {
			n++
			prio, tier := int64(0), "normal"
			switch r := rand.Float64(); {
			case r < 0.10:
				prio, tier = 9, "CRITICAL"
			case r < 0.30:
				prio, tier = 5, "express"
			}
			poison := rand.Float64() < 0.02
			delay := 0.0
			if rand.Float64() < 0.15 {
				delay = 3 + rand.Float64()*5
			}
			req := map[string]any{
				"body":       orderBody{OrderID: n, Tier: tier, Poison: poison},
				"priority":   prio,
				"delay_secs": delay,
			}
			var res struct {
				ID uint64 `json:"id"`
			}
			if err := c.do("POST", "/api/queues/orders/messages", req, &res); err != nil {
				log.Printf("demo: producer error: %v", err)
				sleep(ctx, time.Second)
				continue
			}
			note := ""
			if delay > 0 {
				note = fmt.Sprintf(" (scheduled +%.1fs)", delay)
			}
			if poison {
				note += " [poison]"
			}
			log.Printf("demo: produced order %d as msg #%d prio=%d %s%s", n, res.ID, prio, tier, note)
			sleep(ctx, time.Duration(200+rand.Intn(400))*time.Millisecond)
		}
	}()

	// Alert producer for the LIFO queue.
	wg.Add(1)
	go func() {
		defer wg.Done()
		n := 0
		for ctx.Err() == nil {
			n++
			req := map[string]any{"body": map[string]any{"alert": n, "at": time.Now().Format(time.TimeOnly)}}
			if err := c.do("POST", "/api/queues/alerts/messages", req, nil); err == nil {
				log.Printf("demo: raised alert %d (LIFO: newest handled first)", n)
			}
			sleep(ctx, 2*time.Second)
		}
	}()

	// Order workers: long-poll, simulate work, sometimes fail.
	for w := 1; w <= *workers; w++ {
		wg.Add(1)
		go func(w int) {
			defer wg.Done()
			for ctx.Err() == nil {
				var res struct {
					Messages []delivery `json:"messages"`
				}
				err := c.do("POST", "/api/queues/orders/dequeue",
					map[string]any{"max_messages": 1, "wait_secs": 5}, &res)
				if err != nil {
					if ctx.Err() == nil {
						log.Printf("demo: worker %d dequeue error: %v", w, err)
						sleep(ctx, time.Second)
					}
					continue
				}
				for _, d := range res.Messages {
					var ob orderBody
					json.Unmarshal(d.Message.Body, &ob)
					settle := map[string]any{"id": d.Message.ID, "lease_token": d.LeaseToken}
					if ob.Poison {
						log.Printf("demo: worker %d: order %d is POISON (attempt %d/3) -> nack",
							w, ob.OrderID, d.Message.DeliveryCount)
						c.do("POST", "/api/queues/orders/nack", settle, nil)
						continue
					}
					if rand.Float64() < 0.08 {
						log.Printf("demo: worker %d: transient failure on order %d -> nack (retry in 1s)",
							w, ob.OrderID)
						settle["delay_secs"] = 1
						c.do("POST", "/api/queues/orders/nack", settle, nil)
						continue
					}
					sleep(ctx, time.Duration(100+rand.Intn(500))*time.Millisecond)
					if err := c.do("POST", "/api/queues/orders/ack", settle, nil); err == nil {
						log.Printf("demo: worker %d: processed order %d (prio=%d %s)",
							w, ob.OrderID, d.Message.Priority, ob.Tier)
					}
				}
			}
		}(w)
	}

	// One worker drains the LIFO alerts queue.
	wg.Add(1)
	go func() {
		defer wg.Done()
		for ctx.Err() == nil {
			var res struct {
				Messages []delivery `json:"messages"`
			}
			err := c.do("POST", "/api/queues/alerts/dequeue",
				map[string]any{"max_messages": 1, "wait_secs": 5}, &res)
			if err != nil {
				sleep(ctx, time.Second)
				continue
			}
			for _, d := range res.Messages {
				log.Printf("demo: alert-handler: handling %s", string(d.Message.Body))
				c.do("POST", "/api/queues/alerts/ack",
					map[string]any{"id": d.Message.ID, "lease_token": d.LeaseToken}, nil)
			}
		}
	}()

	log.Printf("demo: running against %s — watch the dashboard. Ctrl-C to stop.", *server)
	log.Printf("demo: try killing the qmax server mid-run and restarting it: no acked message is lost.")
	<-ctx.Done()
	log.Printf("demo: stopping...")
	wg.Wait()
}

func sleep(ctx context.Context, d time.Duration) {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
	case <-t.C:
	}
}
