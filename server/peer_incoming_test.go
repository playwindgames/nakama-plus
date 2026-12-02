// Copyright 2026 Playwind. Patch layer L8 (peer incoming recover) tests.
package server

import (
	"context"
	"testing"
	"time"

	"github.com/doublemo/nakama-kit/pb"
	"go.uber.org/zap"
	"go.uber.org/zap/zaptest/observer"
	"google.golang.org/protobuf/proto"
)

// panicPing 构造一条处理时必然 panic 的消息：带 inbox 的 Ping 请求会回包，
// 回包要查 s.members —— 测试里的 LocalPeer 没有初始化 members（nil）⇒ 空指针 panic。
func panicPing(t *testing.T) *peerMsg {
	b, err := proto.Marshal(&pb.Frame{
		Inbox:   "x",
		Node:    "other",
		Payload: &pb.Frame_Envelope{Envelope: &pb.Peer_Envelope{Cid: "REQ", Payload: &pb.Peer_Envelope_Ping{Ping: "PING"}}},
	})
	if err != nil {
		t.Fatal(err)
	}
	return &peerMsg{msgType: PeerMsg_NOTIFY, data: b}
}

func TestProcessIncomingSurvivesPanic(t *testing.T) {
	core, logs := observer.New(zap.DebugLevel)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	s := &LocalPeer{logger: zap.New(core), ctx: ctx, msgChan: make(chan *peerMsg, 4)}

	done := make(chan struct{})
	go func() {
		s.processIncoming()
		close(done)
	}()

	// 两条都会 panic：第一条之后循环必须还活着，第二条也被处理（同样被逐条兜住）
	s.msgChan <- panicPing(t)
	s.msgChan <- panicPing(t)

	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) && logs.FilterMessage("Recovered from panic handling peer message").Len() < 2 {
		time.Sleep(10 * time.Millisecond)
	}
	if n := logs.FilterMessage("Recovered from panic handling peer message").Len(); n != 2 {
		t.Fatalf("逐条 recover 次数 = %d，want 2（第一次 panic 后循环没有继续）；外层 recover 次数 = %d",
			n, logs.FilterMessage("Recovered from panic in processIncoming").Len())
	}
	select {
	case <-done:
		t.Fatal("processIncoming 退出了")
	default:
	}
}
