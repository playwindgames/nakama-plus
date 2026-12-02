// Copyright 2026 Playwind. Patch layer L10 (remote untrack node key) tests.
package server

import (
	"context"
	"testing"

	"github.com/gofrs/uuid/v5"
)

// 远端复制来的在线记录以远端节点名为键存放；Untrack(..., otherNode) 必须用该节点名查找（U3）。
// 用 hidden 记录：不产生在线事件，不需要 status registry / 事件分发。
func TestUntrackRemoteNode(t *testing.T) {
	tr := StartLocalTracker(logger, cfg, NewLocalSessionRegistry(metrics), nil, metrics, protojsonMarshaler)
	defer tr.Stop()

	stream := PresenceStream{Mode: StreamModeChannel, Label: "room"}
	sid, uid := uuid.Must(uuid.NewV4()), uuid.Must(uuid.NewV4())
	ops := []*TrackerOp{{Stream: stream, Meta: PresenceMeta{Hidden: true}}}

	if !tr.TrackMulti(context.Background(), sid, ops, uid, "other") {
		t.Fatal("远端 TrackMulti 返回 false")
	}
	if n := len(tr.ListByStream(stream, true, true)); n != 1 {
		t.Fatalf("远端记录数 = %d, want 1", n)
	}

	// 对照：不带节点名的 Untrack 是本地路径，不应碰远端记录
	tr.Untrack(sid, stream, uid)
	if n := len(tr.ListByStream(stream, true, true)); n != 1 {
		t.Fatalf("本地 Untrack 误删了远端记录：剩 %d", n)
	}

	tr.Untrack(sid, stream, uid, "other")
	if n := len(tr.ListByStream(stream, true, true)); n != 0 {
		t.Fatalf("远端 Untrack 没有生效：剩 %d 条（U3）", n)
	}
}
