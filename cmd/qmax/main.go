// Command qmax runs the QMax broker: a durable, concurrent HTTP queue with
// composable FIFO/LIFO, priority and delay semantics, plus a web dashboard.
package main

import (
	"context"
	"errors"
	"flag"
	"log"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"qmax/internal/api"
	"qmax/internal/broker"
)

func main() {
	addr := flag.String("addr", ":8080", "listen address")
	dataDir := flag.String("data", "./qmax-data", "data directory (WAL + snapshots)")
	noFsync := flag.Bool("no-fsync", false, "relax durability: fsync only on rotation/checkpoint/close (survives process crash, not power loss)")
	flag.Parse()

	start := time.Now()
	b, err := broker.Open(broker.Options{Dir: *dataDir, NoFsync: *noFsync})
	if err != nil {
		log.Fatalf("qmax: failed to open broker: %v", err)
	}
	log.Printf("qmax: recovered state from %s in %s", *dataDir, time.Since(start).Round(time.Millisecond))
	for _, info := range b.List() {
		log.Printf("qmax: queue %q (%s): %d ready, %d delayed",
			info.Config.Name, info.Config.Ordering, info.Stats.Ready, info.Stats.Delayed)
	}

	srv := &http.Server{
		Addr:              *addr,
		Handler:           api.NewHandler(b),
		ReadHeaderTimeout: 10 * time.Second,
	}

	go func() {
		log.Printf("qmax: listening on %s (dashboard at http://localhost%s)", *addr, *addr)
		if err := srv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			log.Fatalf("qmax: server error: %v", err)
		}
	}()

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	<-ctx.Done()

	log.Printf("qmax: shutting down...")
	shutdownCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if err := srv.Shutdown(shutdownCtx); err != nil {
		log.Printf("qmax: http shutdown: %v", err)
	}
	if err := b.Close(); err != nil {
		log.Printf("qmax: broker close: %v", err)
	}
	log.Printf("qmax: bye")
}
