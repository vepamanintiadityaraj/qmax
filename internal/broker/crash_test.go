package broker

import (
	"bufio"
	"context"
	"encoding/json"
	"fmt"
	"os"
	"os/exec"
	"strconv"
	"strings"
	"testing"
	"time"

	"qmax/internal/queue"
)

// TestCrashDurability is the headline durability test: it re-executes the
// test binary as a child process that floods the broker with enqueues,
// printing each message ID only AFTER the broker acknowledged it as durable
// (i.e. after the WAL fsync). The parent SIGKILLs the child mid-flood — the
// moral equivalent of a power cut — then recovers the directory and verifies
// that every acknowledged message survived. Small segment/checkpoint sizes
// force WAL rotations and snapshots to happen during the flood, so the crash
// can land in the middle of those too.
func TestCrashDurability(t *testing.T) {
	if os.Getenv("QMAX_CRASH_CHILD") == "1" {
		crashChild()
		return
	}
	if testing.Short() {
		t.Skip("skipping subprocess crash test in -short mode")
	}

	for round := 0; round < 3; round++ {
		t.Run(fmt.Sprintf("round-%d", round), func(t *testing.T) {
			dir := t.TempDir()
			cmd := exec.Command(os.Args[0], "-test.run", "^TestCrashDurability$")
			cmd.Env = append(os.Environ(), "QMAX_CRASH_CHILD=1", "QMAX_CRASH_DIR="+dir)
			stdout, err := cmd.StdoutPipe()
			if err != nil {
				t.Fatal(err)
			}
			cmd.Stderr = os.Stderr
			if err := cmd.Start(); err != nil {
				t.Fatal(err)
			}

			// Collect durably-acknowledged IDs, then pull the plug.
			acked := make(map[uint64]bool)
			sc := bufio.NewScanner(stdout)
			limit := 100 + round*150
			for sc.Scan() {
				line := sc.Text()
				if !strings.HasPrefix(line, "ENQ ") {
					continue
				}
				id, err := strconv.ParseUint(strings.TrimPrefix(line, "ENQ "), 10, 64)
				if err != nil {
					t.Fatalf("bad child output %q", line)
				}
				acked[id] = true
				if len(acked) >= limit {
					break
				}
			}
			if err := cmd.Process.Kill(); err != nil { // SIGKILL: no cleanup runs
				t.Fatal(err)
			}
			cmd.Wait()
			if len(acked) == 0 {
				t.Fatal("child produced no messages")
			}

			// Recover and verify every acknowledged message survived.
			b, err := Open(Options{Dir: dir, TickInterval: 10 * time.Millisecond})
			if err != nil {
				t.Fatalf("recovery failed after crash: %v", err)
			}
			defer b.Close()
			survived := make(map[uint64]bool)
			for {
				ds, err := b.Dequeue(context.Background(), "crash", 100, 0, time.Minute)
				if err != nil {
					t.Fatal(err)
				}
				if len(ds) == 0 {
					break
				}
				for _, d := range ds {
					survived[d.Message.ID] = true
				}
			}
			for id := range acked {
				if !survived[id] {
					t.Errorf("message %d was acknowledged as durable but lost in the crash", id)
				}
			}
			t.Logf("round %d: %d acknowledged, %d recovered (extras are unacked in-flight enqueues, which is fine)",
				round, len(acked), len(survived))
		})
	}
}

// crashChild runs inside the subprocess: flood enqueues and report each
// durable ID on stdout until we are killed.
func crashChild() {
	dir := os.Getenv("QMAX_CRASH_DIR")
	b, err := Open(Options{
		Dir:             dir,
		TickInterval:    10 * time.Millisecond,
		SegmentMaxBytes: 16 << 10, // force frequent rotation
		CheckpointBytes: 64 << 10, // and frequent checkpoints
	})
	if err != nil {
		fmt.Fprintf(os.Stderr, "child: open: %v\n", err)
		os.Exit(1)
	}
	if _, _, err := b.CreateQueue(queue.Config{Name: "crash"}); err != nil {
		fmt.Fprintf(os.Stderr, "child: create: %v\n", err)
		os.Exit(1)
	}
	out := bufio.NewWriter(os.Stdout)
	for i := 0; ; i++ {
		m, err := b.Enqueue("crash", json.RawMessage(fmt.Sprintf(`{"n":%d}`, i)), int64(i%10), 0)
		if err != nil {
			fmt.Fprintf(os.Stderr, "child: enqueue: %v\n", err)
			os.Exit(1)
		}
		// Only report after Enqueue returned, i.e. after the WAL fsync.
		fmt.Fprintf(out, "ENQ %d\n", m.ID)
		out.Flush()
	}
}
