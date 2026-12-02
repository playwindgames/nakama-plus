// Copyright 2026 Playwind. Patch layer L9 (push_pull_interval) tests.
package server

import (
	"testing"
	"time"

	"github.com/hashicorp/memberlist"
)

func TestPeerConfigPushPull(t *testing.T) {
	lan := memberlist.DefaultLANConfig()

	t.Run("不配置：全部是 LAN 默认值", func(t *testing.T) {
		c := NewPeerConfig()
		c.PushPullInterval, c.ProbeInterval, c.GossipInterval, c.ProbeTimeout = 0, 0, 0, 0
		got := toMemberlistConfig(nil, "n", c)
		if got.PushPullInterval != lan.PushPullInterval || got.ProbeInterval != lan.ProbeInterval {
			t.Fatalf("push_pull=%v probe=%v, want %v %v", got.PushPullInterval, got.ProbeInterval, lan.PushPullInterval, lan.ProbeInterval)
		}
	})

	t.Run("push_pull_interval 生效且不再改动 ProbeInterval（U5）", func(t *testing.T) {
		c := NewPeerConfig()
		c.PushPullInterval, c.ProbeInterval = 45, 0
		got := toMemberlistConfig(nil, "n", c)
		if got.PushPullInterval != 45*time.Second {
			t.Fatalf("PushPullInterval = %v, want 45s", got.PushPullInterval)
		}
		if got.ProbeInterval != lan.ProbeInterval {
			t.Fatalf("ProbeInterval = %v, want LAN default %v", got.ProbeInterval, lan.ProbeInterval)
		}
	})

	t.Run("单位不变：gossip_interval / probe_timeout 仍按秒（审查 S5：不改既有语义）", func(t *testing.T) {
		c := NewPeerConfig()
		c.GossipInterval, c.ProbeTimeout = 1, 2
		got := toMemberlistConfig(nil, "n", c)
		if got.GossipInterval != time.Second || got.ProbeTimeout != 2*time.Second {
			t.Fatalf("gossip=%v probe_timeout=%v", got.GossipInterval, got.ProbeTimeout)
		}
	})
}
