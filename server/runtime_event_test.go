package server

import (
	"context"
	"testing"
	"time"

	"go.uber.org/atomic"
)

func TestRuntimeEventQueueDrain(t *testing.T) {
	cfg := NewConfig(logger)
	cfg.Runtime.EventQueueWorkers = 2
	q := NewRuntimeEventQueue(logger, cfg, metrics)
	defer q.Stop()

	done := atomic.NewInt32(0)
	for i := 0; i < 20; i++ {
		q.Queue(func() { time.Sleep(time.Millisecond); done.Inc() })
	}
	q.Drain(context.Background())
	if done.Load() != 20 {
		t.Fatalf("drained after %d of 20 events", done.Load())
	}

	release := make(chan struct{})
	q.Queue(func() { <-release })
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancel()
	q.Drain(ctx) // Must return although an event is still running.
	close(release)
}
