// Copyright 2026 Playwind. Patch layer L15 (direct binary log send) tests.
package server

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/doublemo/nakama-kit/pb"
	"github.com/gofrs/uuid/v5"
	"github.com/hashicorp/memberlist"
	"go.uber.org/zap"
	"go.uber.org/zap/zaptest/observer"
)

// ---------- 记录型发送函数 ----------

type sendRecorder struct {
	mu    sync.Mutex
	got   map[string][][]byte
	block map[string]chan struct{} // 非 nil 时，发给该节点会阻塞到通道关闭
	gone  map[string]bool          // 模拟节点已不在成员中
	cond  *sync.Cond
}

func newSendRecorder() *sendRecorder {
	r := &sendRecorder{got: map[string][][]byte{}, block: map[string]chan struct{}{}, gone: map[string]bool{}}
	r.cond = sync.NewCond(&r.mu)
	return r
}

func (r *sendRecorder) send(name string, msg []byte) (bool, error) {
	r.mu.Lock()
	b := r.block[name]
	gone := r.gone[name]
	r.mu.Unlock()
	if gone {
		return false, nil
	}
	if b != nil {
		<-b
	}
	r.mu.Lock()
	r.got[name] = append(r.got[name], msg)
	r.cond.Broadcast()
	r.mu.Unlock()
	return true, nil
}

func (r *sendRecorder) count(name string) int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return len(r.got[name])
}

// waitCount 等到某节点收到 n 条或超时，返回实际条数
func (r *sendRecorder) waitCount(name string, n int, timeout time.Duration) int {
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if c := r.count(name); c >= n {
			return c
		}
		time.Sleep(2 * time.Millisecond)
	}
	return r.count(name)
}

// ---------- U1：presence / 匹配 / 组队日志走直发 ----------

type recordingBinlogPeer struct {
	Peer
	mu      sync.Mutex
	toQueue []bool
}

func (p *recordingBinlogPeer) BinaryLogBroadcast(_ *pb.BinaryLog, toQueue bool) {
	p.mu.Lock()
	p.toQueue = append(p.toQueue, toQueue)
	p.mu.Unlock()
}

func TestL15PresenceLogsDirect(t *testing.T) {
	tr := StartLocalTracker(logger, cfg, NewLocalSessionRegistry(metrics), nil, metrics, protojsonMarshaler)
	defer tr.Stop()
	rec := &recordingBinlogPeer{}
	tr.SetPeer(rec)
	lt := tr.(*LocalTracker)

	sid, uid := uuid.Must(uuid.NewV4()), uuid.Must(uuid.NewV4())
	stream := PresenceStream{Mode: StreamModeStatus, Subject: uid}
	ops := []*TrackerOp{{Stream: stream, Meta: PresenceMeta{Status: "s"}}}
	lt.TrackPeer(sid, uid, ops)
	lt.UntrackPeer(sid, uid, []*PresenceStream{&stream}, []uint32{uint32(stream.Mode)}, 0, nil)
	lt.UpdateTrackPeer(sid, uid, ops)

	if len(rec.toQueue) != 3 {
		t.Fatalf("broadcasts = %d, want 3", len(rec.toQueue))
	}
	for i, q := range rec.toQueue {
		if q {
			t.Fatalf("presence log #%d 走了 gossip 队列（toQueue=true），应直发", i)
		}
	}
}

func TestL15MatchmakerPartyLogsDirect(t *testing.T) {
	s := &LocalPeer{logger: zap.NewNop(), endpoint: &fakeEndpoint{name: "n0"}, binaryLogBroadcastChan: make(chan *binaryLogMsg, 32)}
	s.MatchmakerAdd(&pb.MatchmakerExtract{})
	s.MatchmakerRemoveSession("s", "t")
	s.MatchmakerRemoveSessionAll("s")
	s.MatchmakerRemoveParty("p", "t")
	s.MatchmakerRemovePartyAll("p")
	s.MatchmakerRemoveAll("n0")
	s.MatchmakerRemove([]string{"t"})
	s.PartyCreate(&PartyIndexEntry{Id: "p"})
	s.PartyClose("p")
	close(s.binaryLogBroadcastChan)
	n := 0
	for m := range s.binaryLogBroadcastChan {
		n++
		if m.toQueue {
			t.Fatalf("log %T 走了 gossip 队列（toQueue=true），应直发", m.msg.Payload)
		}
	}
	if n != 9 {
		t.Fatalf("logs = %d, want 9", n)
	}
}

// processBinaryLogBroadcast：直发日志给每个非本节点成员各入队一次，不进 gossip 队列
func TestL15BroadcastEnqueuesEveryMember(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	rec := newSendRecorder()
	s := &LocalPeer{
		ctx:                    ctx,
		logger:                 zap.NewNop(),
		endpoint:               &fakeEndpoint{name: "n0"},
		members:                &MapOf[string, Endpoint]{},
		binaryLogBroadcastChan: make(chan *binaryLogMsg, 16),
		binaryLog:              NewLocalBinaryLog(zap.NewNop(), "n0"),
		transmitLimitedQueue:   &memberlist.TransmitLimitedQueue{NumNodes: func() int { return 3 }, RetransmitMult: 4},
	}
	s.senders = newPeerSenders(zap.NewNop(), 16, rec.send)
	for _, n := range []string{"n0", "n1", "n2"} {
		s.members.Store(n, &fakeEndpoint{name: n})
	}
	go s.processBinaryLogBroadcast()
	s.BinaryLogBroadcast(&pb.BinaryLog{Payload: &pb.BinaryLog_PartyClose{PartyClose: "p"}}, false)

	for _, n := range []string{"n1", "n2"} {
		if got := rec.waitCount(n, 1, time.Second); got != 1 {
			t.Fatalf("%s received %d, want 1", n, got)
		}
	}
	time.Sleep(20 * time.Millisecond)
	if got := rec.count("n0"); got != 0 {
		t.Fatalf("self received %d", got)
	}
	if q := s.transmitLimitedQueue.NumQueued(); q != 0 {
		t.Fatalf("gossip queue has %d", q)
	}
}

// ---------- U2：慢节点不阻塞其他节点 ----------

func TestL15SlowPeerDoesNotBlockOthers(t *testing.T) {
	rec := newSendRecorder()
	release := make(chan struct{})
	rec.block["slow"] = release
	p := newPeerSenders(zap.NewNop(), 16, rec.send)
	defer p.closeAll()
	defer close(release)

	start := time.Now()
	p.enqueue("slow", []byte("a"))
	p.enqueue("fast", []byte("a"))
	if got := rec.waitCount("fast", 1, 100*time.Millisecond); got != 1 {
		t.Fatalf("fast peer got %d within 100ms while slow peer is blocked", got)
	}
	if time.Since(start) > 100*time.Millisecond {
		t.Fatalf("enqueue blocked for %v", time.Since(start))
	}
}

// ---------- U3：同一节点按入队顺序发送 ----------

func TestL15PerPeerOrder(t *testing.T) {
	rec := newSendRecorder()
	p := newPeerSenders(zap.NewNop(), 256, rec.send)
	defer p.closeAll()
	const n = 200
	for i := 0; i < n; i++ {
		p.enqueue("a", []byte{byte(i), byte(i >> 8)})
	}
	if got := rec.waitCount("a", n, 2*time.Second); got != n {
		t.Fatalf("got %d, want %d", got, n)
	}
	rec.mu.Lock()
	defer rec.mu.Unlock()
	for i, m := range rec.got["a"] {
		if int(m[0])|int(m[1])<<8 != i {
			t.Fatalf("message #%d out of order: %v", i, m)
		}
	}
}

// ---------- U4：队列满丢弃、计数、不阻塞 ----------

func TestL15QueueFullDropsAndCounts(t *testing.T) {
	core, logs := observer.New(zap.WarnLevel)
	rec := newSendRecorder()
	release := make(chan struct{})
	rec.block["a"] = release
	p := newPeerSenders(zap.New(core), 2, rec.send)
	defer p.closeAll()

	start := time.Now()
	for i := 0; i < 10; i++ {
		p.enqueue("a", []byte{byte(i)})
	}
	if d := time.Since(start); d > 50*time.Millisecond {
		t.Fatalf("enqueue blocked %v on full queue", d)
	}
	p.mu.Lock()
	ps := p.senders["a"]
	p.mu.Unlock()
	// 1 条在途（被 send 阻塞）+ 2 条在队列 ⇒ 至少丢 7 条（goroutine 还没取走第一条时丢 8 条）
	if d := ps.drop.Load(); d < 7 || d > 8 {
		t.Fatalf("dropped = %d, want 7..8", d)
	}
	entries := logs.FilterMessage("Peer send queue full, dropping binary log").All()
	if len(entries) != 1 {
		t.Fatalf("warn logs = %d, want 1 (rate limited)", len(entries))
	}
	close(release)
}

// ---------- U5：节点离开 / 同名重新加入 / 关停 ----------

func TestL15CloseNodeAndRejoin(t *testing.T) {
	rec := newSendRecorder()
	release := make(chan struct{})
	rec.block["a"] = release
	p := newPeerSenders(zap.NewNop(), 16, rec.send)
	defer p.closeAll()

	p.enqueue("a", []byte("old-1"))
	p.mu.Lock()
	old := p.senders["a"]
	p.mu.Unlock()
	time.Sleep(10 * time.Millisecond) // 让旧 goroutine 卡在 send 里

	p.closeNode("a")
	rec.mu.Lock()
	delete(rec.block, "a") // 新加入的节点发送正常
	rec.mu.Unlock()
	p.enqueue("a", []byte("new-1"))
	p.mu.Lock()
	cur := p.senders["a"]
	p.mu.Unlock()
	if cur == nil || cur == old {
		t.Fatal("rejoin did not create a new sender")
	}

	close(release) // 旧 goroutine 发完在途的这一条后看到 stop 退出，调用 remove(old)
	time.Sleep(30 * time.Millisecond)
	p.mu.Lock()
	after := p.senders["a"]
	p.mu.Unlock()
	if after != cur {
		t.Fatal("old sender's exit removed the new sender for the same node")
	}
	p.enqueue("a", []byte("new-2"))
	if got := rec.waitCount("a", 3, time.Second); got != 3 { // old-1（在途）+ new-1 + new-2
		t.Fatalf("got %d, want 3", got)
	}
}

func TestL15SenderExitsWhenNodeGone(t *testing.T) {
	rec := newSendRecorder()
	rec.gone["a"] = true
	p := newPeerSenders(zap.NewNop(), 16, rec.send)
	defer p.closeAll()
	p.enqueue("a", []byte("x"))
	deadline := time.Now().Add(time.Second)
	for time.Now().Before(deadline) {
		p.mu.Lock()
		_, ok := p.senders["a"]
		p.mu.Unlock()
		if !ok {
			return
		}
		time.Sleep(2 * time.Millisecond)
	}
	t.Fatal("sender for a departed node did not exit")
}

func TestL15CloseAll(t *testing.T) {
	rec := newSendRecorder()
	p := newPeerSenders(zap.NewNop(), 16, rec.send)
	p.enqueue("a", []byte("x"))
	rec.waitCount("a", 1, time.Second)
	p.closeAll()
	p.enqueue("a", []byte("y"))
	time.Sleep(20 * time.Millisecond)
	if got := rec.count("a"); got != 1 {
		t.Fatalf("got %d after closeAll, want 1", got)
	}
	p.mu.Lock()
	n := len(p.senders)
	p.mu.Unlock()
	if n != 0 {
		t.Fatalf("senders after closeAll = %d", n)
	}
}

// ---------- U6：RetransmitMult 默认值 ----------

func TestL15RetransmitMultDefault(t *testing.T) {
	if got, want := NewPeerConfig().retransmitMult(), memberlist.DefaultLANConfig().RetransmitMult; got != want || got == 0 {
		t.Fatalf("default retransmitMult = %d, want memberlist default %d", got, want)
	}
	c := NewPeerConfig()
	c.RetransmitMult = 7
	if got := c.Clone().retransmitMult(); got != 7 {
		t.Fatalf("configured retransmitMult = %d, want 7", got)
	}
}

func TestL15PeerSendQueueSize(t *testing.T) {
	if got := NewPeerConfig().peerSendQueueSize(); got != 4096 {
		t.Fatalf("default = %d", got)
	}
	c := NewPeerConfig()
	c.PeerSendQueueSize = 1024
	if got := c.Clone().peerSendQueueSize(); got != 1024 {
		t.Fatalf("clone = %d", got)
	}
}

// ---------- U7：版本号严格递增（时钟回拨） ----------

func TestL15VersionMonotonic(t *testing.T) {
	b := NewLocalBinaryLog(zap.NewNop(), "n0")
	future := time.Now().Add(time.Hour).UnixNano()
	b.version.Store(future) // 模拟之前时钟快了一小时、现在被 NTP 拨回
	if v := b.RefreshVersion(); v <= future {
		t.Fatalf("version went backwards: %d <= %d", v, future)
	}
	prev := b.GetVersion()
	for i := 0; i < 1000; i++ {
		v := b.RefreshVersion()
		if v <= prev {
			t.Fatalf("version not strictly increasing: %d <= %d", v, prev)
		}
		prev = v
	}
}

// ---------- U8：接收端处理 UpdateTrack ----------

func TestL15ReceiveUpdateTrack(t *testing.T) {
	tr := StartLocalTracker(logger, cfg, NewLocalSessionRegistry(metrics), nil, metrics, protojsonMarshaler)
	defer tr.Stop()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	s := &LocalPeer{
		ctx:       ctx,
		logger:    zap.NewNop(),
		endpoint:  &fakeEndpoint{name: "n0"},
		tracker:   tr,
		binaryLog: NewLocalBinaryLog(zap.NewNop(), "n0"),
	}

	sid, uid := uuid.Must(uuid.NewV4()), uuid.Must(uuid.NewV4())
	stream := PresenceStream{Mode: StreamModeChannel, Label: "room"}
	if !tr.TrackMulti(ctx, sid, []*TrackerOp{{Stream: stream, Meta: PresenceMeta{Hidden: true, Status: "old"}}}, uid, "n1") {
		t.Fatal("seed remote track failed")
	}

	s.handleBinaryLog(&pb.BinaryLog{
		Node:    "n1",
		Version: 1,
		Payload: &pb.BinaryLog_UpdateTrack{UpdateTrack: &pb.Presence{
			SessionID: sid.String(),
			UserID:    uid.String(),
			Stream:    []*pb.PresenceStream{presenceStream2PB(stream)},
			Meta:      []*pb.PresenceMeta{presenceMeta2PB(PresenceMeta{Hidden: true, Status: "new"})},
		}},
	})

	ps := tr.ListByStream(stream, true, true)
	if len(ps) != 1 {
		t.Fatalf("presences = %d, want 1", len(ps))
	}
	if ps[0].Meta.Status != "new" || ps[0].ID.Node != "n1" {
		t.Fatalf("after UpdateTrack: status=%q node=%q, want new/n1", ps[0].Meta.Status, ps[0].ID.Node)
	}
}

// ---------- U9：乱序跳过计数 + 限频 Warn ----------

func TestL15SkipCountedAndRateLimited(t *testing.T) {
	core, logs := observer.New(zap.WarnLevel)
	s := &LocalPeer{logger: zap.New(core), endpoint: &fakeEndpoint{name: "n0"}, binaryLog: NewLocalBinaryLog(zap.NewNop(), "n0")}
	s.binaryLog.SetVersionByNode("n1", 100)
	for i := 0; i < 5; i++ {
		s.handleBinaryLog(&pb.BinaryLog{Node: "n1", Version: int64(90 + i), Payload: &pb.BinaryLog_PartyClose{PartyClose: "p"}})
	}
	if got := s.binaryLogSkipped.Load(); got != 5 {
		t.Fatalf("skipped = %d, want 5", got)
	}
	entries := logs.FilterMessage("Skipped out-of-order binary log; presence is repaired by full state sync, leaderboards by database sync").All()
	if len(entries) != 1 {
		t.Fatalf("warn logs = %d, want 1 (rate limited)", len(entries))
	}
	if got := s.binaryLog.GetVersionByNode("n1"); got != 100 {
		t.Fatalf("version moved to %d on skip", got)
	}
}
