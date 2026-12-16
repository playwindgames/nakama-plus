// Copyright 2026 Playwind. Patch layer L14 (etcd registration self-heal) tests.
package server

import (
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	uberatomic "go.uber.org/atomic"
	"go.uber.org/zap"
	"go.uber.org/zap/zapcore"
)

type fakeHealthPeer struct {
	*fakePeer
	healthy bool
}

func (p *fakeHealthPeer) RegistrationHealthy() bool { return p.healthy }

// U7（R1）：本节点注册不健康时，即使哈希环把榜派给本节点、即使本节点是 leader，也不执行 ——
// 其他节点此时可能已把本节点移出环、接手了这个榜，本节点执行就是重复发奖。
func TestLeaderboardSchedulerFnCanRunSkipsWhenRegistrationUnhealthy(t *testing.T) {
	const local = "nakama-n0"
	cases := []struct {
		name    string
		node    string
		leader  bool
		healthy bool
		want    bool
	}{
		{"健康 + 归本节点", local, false, true, true},
		{"不健康 + 归本节点", local, false, false, false},
		{"不健康 + 环为空 + leader", "", true, false, false},
		{"健康 + 归别人", "nakama-n1", false, true, false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			logger := zap.New(zapcore.NewNopCore())
			cache := newTestLeaderboardCache(logger)
			cache.Insert("far", true, 0, 0, "0 0 1 1 *", "{}", time.Now().UTC().Unix(), false)
			ls := newTestScheduler(logger, cache)
			ls.started = false
			ls.config = cfg
			defer stopTestScheduler(ls)

			peer := &uberatomic.Value{}
			peer.Store(Peer(&fakeHealthPeer{
				fakePeer: &fakePeer{
					registry: &fakeRegistry{svc: &fakeRingService{node: tc.node}, ok: true},
					local:    &fakeEndpoint{name: local},
					leader:   tc.leader,
				},
				healthy: tc.healthy,
			}))
			ls.Start(&Runtime{peer: peer})
			require.Equal(t, tc.want, ls.fnCanRun("weekly_r0_b1"))
		})
	}
}
