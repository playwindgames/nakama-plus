// Copyright 2026 Playwind. Patch layer L12 (binary log queue) tests.
package server

import (
	"testing"

	"github.com/doublemo/nakama-kit/pb"
	"go.uber.org/zap"
	"go.uber.org/zap/zaptest/observer"
)

func TestBinaryLogQueueSize(t *testing.T) {
	t.Run("默认 4096（L15 从 16 调大）", func(t *testing.T) {
		if got := NewPeerConfig().binaryLogQueueSize(); got != 4096 {
			t.Fatalf("got %d", got)
		}
	})
	t.Run("配置 1024 生效，且 Clone 后不丢", func(t *testing.T) {
		c := NewPeerConfig()
		c.BinaryLogQueueSize = 1024
		if got := c.Clone().binaryLogQueueSize(); got != 1024 {
			t.Fatalf("clone got %d", got)
		}
	})
	t.Run("非正数回落到默认", func(t *testing.T) {
		c := NewPeerConfig()
		c.BinaryLogQueueSize = -1
		if got := c.binaryLogQueueSize(); got != 4096 {
			t.Fatalf("got %d", got)
		}
	})
}

func TestBinaryLogDropCounted(t *testing.T) {
	core, logs := observer.New(zap.WarnLevel)
	s := &LocalPeer{logger: zap.New(core), binaryLogBroadcastChan: make(chan *binaryLogMsg, 1)}
	for i := 0; i < 3; i++ {
		s.BinaryLogBroadcast(&pb.BinaryLog{Node: "n", Version: int64(i)}, false)
	}
	entries := logs.FilterMessage("Binary log broadcast channel full, dropping message").All()
	if len(entries) != 2 {
		t.Fatalf("drop logs = %d, want 2", len(entries))
	}
	if got := entries[1].ContextMap()["dropped_total"]; got != int64(2) {
		t.Fatalf("dropped_total = %v, want 2", got)
	}
}
