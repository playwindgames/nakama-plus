// Copyright 2026 Playwind. Patch layer L7 (group stream evict) tests.
package server

import (
	"testing"

	"github.com/doublemo/nakama-kit/pb"
	"github.com/gofrs/uuid/v5"
	"go.uber.org/zap"
	"go.uber.org/zap/zaptest/observer"
)

// evictFakeTracker：只实现本层用到的两个方法；其余方法调用会因内嵌 nil 接口而 panic（即「不该被调用」）。
type evictFakeTracker struct {
	Tracker
	presences  []*Presence
	untracked  []uuid.UUID
	panicOnList bool
}

func (f *evictFakeTracker) ListByStream(stream PresenceStream, includeHidden, includeNotHidden bool) []*Presence {
	if f.panicOnList {
		panic("boom")
	}
	return f.presences
}

func (f *evictFakeTracker) Untrack(sessionID uuid.UUID, stream PresenceStream, userID uuid.UUID, otherNode ...string) {
	f.untracked = append(f.untracked, sessionID)
}

type evictFakePeer struct {
	Peer
	sent []*pb.Peer_Envelope
	rel  []bool
}

func (p *evictFakePeer) Broadcast(msg *pb.Peer_Envelope, reliable bool) {
	p.sent = append(p.sent, msg)
	p.rel = append(p.rel, reliable)
}

type evictRouter struct {
	DummyMessageRouter
	peer Peer
}

func (r *evictRouter) GetPeer() (Peer, bool) { return r.peer, r.peer != nil }

func evictPresence(node string, sid, uid uuid.UUID) *Presence {
	return &Presence{ID: PresenceID{Node: node, SessionID: sid}, UserID: uid}
}

func TestEvictLocalStreamUser(t *testing.T) {
	stream := PresenceStream{Mode: StreamModeGroup, Subject: uuid.Must(uuid.NewV4())}
	a, b := uuid.Must(uuid.NewV4()), uuid.Must(uuid.NewV4())
	s1, s2, s3, s4 := uuid.Must(uuid.NewV4()), uuid.Must(uuid.NewV4()), uuid.Must(uuid.NewV4()), uuid.Must(uuid.NewV4())
	ft := &evictFakeTracker{presences: []*Presence{
		evictPresence("me", s1, a),
		evictPresence("me", s2, a), // 同一用户本节点第二个会话（多端）
		evictPresence("me", s3, b), // 别人
		evictPresence("other", s4, a), // 同一用户在别的节点 —— 由那个节点自己处理
	}}

	n := evictLocalStreamUser(ft, "me", stream, a)

	if n != 2 {
		t.Fatalf("count = %d, want 2", n)
	}
	if len(ft.untracked) != 2 || ft.untracked[0] != s1 || ft.untracked[1] != s2 {
		t.Fatalf("untracked = %v, want [%v %v]", ft.untracked, s1, s2)
	}
}

func TestBroadcastStreamUserLeave(t *testing.T) {
	stream := PresenceStream{Mode: StreamModeGroup, Subject: uuid.Must(uuid.NewV4())}
	users := []uuid.UUID{uuid.Must(uuid.NewV4()), uuid.Must(uuid.NewV4()), uuid.Must(uuid.NewV4())}

	t.Run("单机模式不广播也不 panic", func(t *testing.T) {
		broadcastStreamUserLeave(zap.NewNop(), &evictRouter{}, stream, users)
	})

	t.Run("每个用户一条可靠广播，流与用户可往返", func(t *testing.T) {
		fp := &evictFakePeer{}
		broadcastStreamUserLeave(zap.NewNop(), &evictRouter{peer: fp}, stream, users)
		if len(fp.sent) != len(users) {
			t.Fatalf("sent %d, want %d", len(fp.sent), len(users))
		}
		for i, env := range fp.sent {
			if !fp.rel[i] {
				t.Fatalf("broadcast %d not reliable", i)
			}
			m := env.GetStreamUserLeave()
			if m == nil || m.GetUserId() != users[i].String() || pb2PresenceStream(m.GetStream()) != stream {
				t.Fatalf("broadcast %d = %v", i, env)
			}
		}
	})

	t.Run("空名单不广播", func(t *testing.T) {
		fp := &evictFakePeer{}
		broadcastStreamUserLeave(zap.NewNop(), &evictRouter{peer: fp}, stream, nil)
		if len(fp.sent) != 0 {
			t.Fatalf("sent %d, want 0", len(fp.sent))
		}
	})
}

func TestHandleStreamUserLeave(t *testing.T) {
	stream := PresenceStream{Mode: StreamModeGroup, Subject: uuid.Must(uuid.NewV4())}
	a := uuid.Must(uuid.NewV4())
	s1 := uuid.Must(uuid.NewV4())

	t.Run("正常信封：驱逐本地会话", func(t *testing.T) {
		ft := &evictFakeTracker{presences: []*Presence{evictPresence("me", s1, a)}}
		msg := &pb.StreamUserLeave{Stream: presenceStream2PB(stream), UserId: a.String()}
		if n := handleStreamUserLeave(zap.NewNop(), ft, "me", msg); n != 1 || len(ft.untracked) != 1 {
			t.Fatalf("n=%d untracked=%v", n, ft.untracked)
		}
	})

	malformed := map[string]*pb.StreamUserLeave{
		"nil 信封":    nil,
		"缺 stream":  {UserId: a.String()},
		"非法 userId": {Stream: presenceStream2PB(stream), UserId: "not-a-uuid"},
	}
	for name, msg := range malformed {
		t.Run("畸形："+name, func(t *testing.T) {
			ft := &evictFakeTracker{presences: []*Presence{evictPresence("me", s1, a)}}
			core, logs := observer.New(zap.DebugLevel)
			if n := handleStreamUserLeave(zap.New(core), ft, "me", msg); n != 0 || len(ft.untracked) != 0 {
				t.Fatalf("n=%d untracked=%v", n, ft.untracked)
			}
			// 必须是「校验拒绝」，不能是「panic 后被 recover 兜住」—— recover 只是最后一道防线
			if logs.FilterMessage("Recovered from panic in stream user leave.").Len() != 0 {
				t.Fatalf("畸形输入走到了 panic 路径，校验缺失")
			}
		})
	}

	t.Run("下游 panic 被兜住（不能让 peer 处理 goroutine 退出）", func(t *testing.T) {
		ft := &evictFakeTracker{panicOnList: true}
		core, logs := observer.New(zap.DebugLevel)
		msg := &pb.StreamUserLeave{Stream: presenceStream2PB(stream), UserId: a.String()}
		if n := handleStreamUserLeave(zap.New(core), ft, "me", msg); n != 0 {
			t.Fatalf("n=%d", n)
		}
		if logs.FilterMessage("Recovered from panic in stream user leave.").Len() != 1 {
			t.Fatalf("panic 没有被记录")
		}
	})
}

func TestKeysOf(t *testing.T) {
	a, b := uuid.Must(uuid.NewV4()), uuid.Must(uuid.NewV4())
	got := keysOf(map[uuid.UUID]struct{}{a: {}, b: {}})
	if len(got) != 2 || !((got[0] == a && got[1] == b) || (got[0] == b && got[1] == a)) {
		t.Fatalf("keysOf = %v", got)
	}
}
