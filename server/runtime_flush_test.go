package server

import (
	"testing"
	"time"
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
	r.FlushEvents()
	if !finished {
		t.Error("returned before every consumer was done")
	}
	(&Runtime{eventFunctions: &RuntimeEventFunctions{}}).FlushEvents()
}
