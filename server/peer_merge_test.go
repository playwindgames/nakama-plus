// Copyright 2026 Playwind. Patch layer L11 (merge self-heal) tests.
package server

import (
	"context"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/doublemo/nakama-kit/pb"
	"github.com/gofrs/uuid/v5"
)

func TestSelectMergeTargets(t *testing.T) {
	seen := map[string]int64{"sender": 100, "third": 50, "me": 7}
	get := func(n string) int64 { return seen[n] }
	cases := []struct {
		name          string
		node          string
		version       int64
		wantTracker   bool
		wantOther     bool
	}{
		{"发送方自身、版本相等 → 只替换在线记录（L11 放宽）", "sender", 100, true, false},
		{"发送方自身、版本更大 → 两边都处理", "sender", 101, true, true},
		{"发送方自身、版本更小 → 都不处理", "sender", 99, false, false},
		{"第三方节点、版本相等 → 都不处理（不扩散别人的丢失）", "third", 50, false, false},
		{"第三方节点、版本更大 → 两边都处理（原逻辑）", "third", 51, true, true},
		{"当前节点 → 都不处理", "me", 1000, false, false},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			state := &pb.State{Node: "sender", Nodes: []*pb.StateNode{{Node: c.node, Version: c.version}}}
			tr, ot := selectMergeTargets(state, "me", get)
			if (tr[c.node] != nil) != c.wantTracker || (ot[c.node] != nil) != c.wantOther {
				t.Fatalf("tracker=%v other=%v, want %v %v", tr[c.node] != nil, ot[c.node] != nil, c.wantTracker, c.wantOther)
			}
		})
	}
}

// ReplaceNodeState 必须原子：并发读者永远不会看到该节点「一条都没有」。
// 对照：用原来的 ClearTrackByNode + MergeRemoteState 两步做同样的替换，读者能观察到空窗。
func TestReplaceNodeStateAtomic(t *testing.T) {
	stream := PresenceStream{Mode: StreamModeChannel, Label: "room"}
	mk := func(n int) []*pb.Presence {
		out := make([]*pb.Presence, n)
		for i := range out {
			out[i] = &pb.Presence{
				SessionID: uuid.Must(uuid.NewV4()).String(),
				UserID:    uuid.Must(uuid.NewV4()).String(),
				Node:      "remote",
				Stream:    []*pb.PresenceStream{presenceStream2PB(stream)},
				Meta:      []*pb.PresenceMeta{{Hidden: true}},
			}
		}
		return out
	}

	observeEmpty := func(t *testing.T, replace func(tr Tracker, ps []*pb.Presence)) int64 {
		tr := StartLocalTracker(logger, cfg, NewLocalSessionRegistry(metrics), nil, metrics, protojsonMarshaler)
		defer tr.Stop()
		tr.MergeRemoteState("remote", mk(200))

		var empty atomic.Int64
		ctx, cancel := context.WithTimeout(context.Background(), 1500*time.Millisecond)
		defer cancel()
		var wg sync.WaitGroup
		wg.Add(1)
		go func() {
			defer wg.Done()
			for ctx.Err() == nil {
				if len(tr.ListByStream(stream, true, true)) == 0 {
					empty.Add(1)
				}
			}
		}()
		for ctx.Err() == nil {
			replace(tr, mk(200))
		}
		wg.Wait()
		return empty.Load()
	}

	t.Run("ReplaceNodeState：读者从不见空", func(t *testing.T) {
		if n := observeEmpty(t, func(tr Tracker, ps []*pb.Presence) { tr.ReplaceNodeState("remote", ps) }); n != 0 {
			t.Fatalf("读者观察到 %d 次空窗", n)
		}
	})

	t.Run("对照：两步替换会出现空窗（证明本测试能看见空窗）", func(t *testing.T) {
		n := observeEmpty(t, func(tr Tracker, ps []*pb.Presence) {
			tr.ClearTrackByNode(map[string]bool{"remote": true})
			tr.MergeRemoteState("remote", ps)
		})
		if n == 0 {
			t.Skip("这次没观察到两步之间的空窗（调度相关）；对照不成立时上面的 PASS 不足为证，重跑")
		}
		t.Logf("两步替换：读者观察到 %d 次空窗", n)
	})
}
