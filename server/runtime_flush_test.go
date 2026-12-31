package server

import (
	"testing"
	"time"

	"go.uber.org/zap"
	"go.uber.org/zap/zapcore"
	"go.uber.org/zap/zaptest/observer"
)

// The time deployments leave for the exit covers the slowest consumer, not the sum of all.
func TestFlushEventsRunsConsumersSideBySide(t *testing.T) {
	first, second := make(chan struct{}), make(chan struct{})
	meet := func(mine, other chan struct{}) func() {
		return func() {
			close(mine)
			select {
			case <-other:
			case <-time.After(5 * time.Second):
				t.Error("a consumer waited for the other one to finish")
			}
		}
	}
	finished := false
	r := &Runtime{eventFunctions: &RuntimeEventFunctions{flushFunctions: []func(){
		meet(first, second), meet(second, first), func() { time.Sleep(50 * time.Millisecond); finished = true },
	}}}
	r.FlushEvents(zap.NewNop())
	if !finished {
		t.Error("returned before every consumer was done")
	}
	(&Runtime{eventFunctions: &RuntimeEventFunctions{}}).FlushEvents(zap.NewNop())
}

// Whatever goes wrong in one consumer, the others still get to finish and the server still shuts down in order.
func TestFlushEventsSurvivesPanic(t *testing.T) {
	core, logs := observer.New(zapcore.ErrorLevel)
	finished := false
	r := &Runtime{eventFunctions: &RuntimeEventFunctions{flushFunctions: []func(){
		func() { panic("broken") }, func() { time.Sleep(50 * time.Millisecond); finished = true },
	}}}
	r.FlushEvents(zap.New(core))
	if !finished {
		t.Error("the other consumer did not finish")
	}
	if logs.Len() != 1 {
		t.Errorf("%d errors logged, want 1", logs.Len())
	}
}
