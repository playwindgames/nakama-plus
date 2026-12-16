// Copyright 2026 Playwind. Patch layer L14 (etcd registration self-heal) tests.
//
// 这里用假 etcd 测「逻辑」；etcd 的真实语义（换租约后撤销旧租约不删键、服务端回复 TTL≤0 时客户端关通道、
// watch 从 revision+1 接续不漏事件）由集成场景 I1–I11 用真实 etcd 断言，见
// nkmta-notes memo/plan/2026-12-16-nakama-plus-l14-etcd-design.md §3。
package server

import (
	"context"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/doublemo/nakama-kit/kit"
	"github.com/doublemo/nakama-kit/pb"
	"go.etcd.io/etcd/api/v3/v3rpc/rpctypes"
	clientv3 "go.etcd.io/etcd/client/v3"
	"go.uber.org/zap"
	"google.golang.org/protobuf/encoding/protojson"
)

// ---------- 假 etcd ----------

type fakeRegBackend struct {
	mu        sync.Mutex
	nextID    int64
	leases    map[int64]bool
	keys      map[string]int64
	values    map[string]string
	kaChans   map[int64]chan *clientv3.LeaseKeepAliveResponse
	activeKA  atomic.Int64
	grants    atomic.Int64
	puts      atomic.Int64
	failGrant atomic.Int64 // >0：接下来这么多次 Grant 失败
	block     atomic.Bool  // true：所有调用阻塞到 ctx 结束（模拟 etcd 不可达）
}

func newFakeRegBackend() *fakeRegBackend {
	return &fakeRegBackend{
		leases:  map[int64]bool{},
		keys:    map[string]int64{},
		values:  map[string]string{},
		kaChans: map[int64]chan *clientv3.LeaseKeepAliveResponse{},
	}
}

func (b *fakeRegBackend) wait(ctx context.Context) error {
	if b.block.Load() {
		<-ctx.Done()
		return ctx.Err()
	}
	return nil
}

func (b *fakeRegBackend) Grant(ctx context.Context, ttl int64) (int64, error) {
	if err := b.wait(ctx); err != nil {
		return 0, err
	}
	if b.failGrant.Load() > 0 {
		b.failGrant.Add(-1)
		return 0, context.DeadlineExceeded
	}
	b.grants.Add(1)
	b.mu.Lock()
	defer b.mu.Unlock()
	b.nextID++
	b.leases[b.nextID] = true
	return b.nextID, nil
}

func (b *fakeRegBackend) Put(ctx context.Context, key, value string, lease int64) error {
	if err := b.wait(ctx); err != nil {
		return err
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	if !b.leases[lease] {
		return rpctypes.ErrLeaseNotFound
	}
	b.puts.Add(1)
	b.keys[key] = lease
	b.values[key] = value
	return nil
}

func (b *fakeRegBackend) KeepAlive(ctx context.Context, lease int64) (<-chan *clientv3.LeaseKeepAliveResponse, error) {
	if err := b.wait(ctx); err != nil {
		return nil, err
	}
	ch := make(chan *clientv3.LeaseKeepAliveResponse, 8)
	b.mu.Lock()
	b.kaChans[lease] = ch
	b.mu.Unlock()
	b.activeKA.Add(1)
	go func() {
		<-ctx.Done()
		b.closeKA(lease)
	}()
	return ch, nil
}

func (b *fakeRegBackend) closeKA(lease int64) {
	b.mu.Lock()
	ch, ok := b.kaChans[lease]
	delete(b.kaChans, lease)
	b.mu.Unlock()
	if ok {
		close(ch)
		b.activeKA.Add(-1)
	}
}

func (b *fakeRegBackend) Revoke(ctx context.Context, lease int64) error {
	if err := b.wait(ctx); err != nil {
		return err
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	delete(b.leases, lease)
	for k, l := range b.keys {
		if l == lease {
			delete(b.keys, k)
		}
	}
	return nil
}

func (b *fakeRegBackend) GetLease(ctx context.Context, key string) (bool, int64, error) {
	if err := b.wait(ctx); err != nil {
		return false, 0, err
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	l, ok := b.keys[key]
	return ok, l, nil
}

func (b *fakeRegBackend) Delete(ctx context.Context, key string) error {
	if err := b.wait(ctx); err != nil {
		return err
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	delete(b.keys, key)
	return nil
}

func (b *fakeRegBackend) Close() error { return nil }

// expireLease 模拟服务端租约过期：租约与挂在上面的键消失，续约通道被关闭。
func (b *fakeRegBackend) expireLease(lease int64) {
	b.mu.Lock()
	delete(b.leases, lease)
	for k, l := range b.keys {
		if l == lease {
			delete(b.keys, k)
		}
	}
	b.mu.Unlock()
	b.closeKA(lease)
}

func (b *fakeRegBackend) snapshot(key string) (bool, int64, string, int) {
	b.mu.Lock()
	defer b.mu.Unlock()
	l, ok := b.keys[key]
	return ok, l, b.values[key], len(b.leases)
}

const testRegKey = "prefix/node-a"

func newTestRegistrar(t *testing.T, b *fakeRegBackend, value func() (string, error)) *peerRegistrar {
	t.Helper()
	r := newPeerRegistrar(zap.NewNop(), b, testRegKey, value)
	r.checkInterval = 20 * time.Millisecond
	r.backoffMin = 5 * time.Millisecond
	r.backoffMax = 20 * time.Millisecond
	r.opTimeout = 200 * time.Millisecond
	r.settle = 0
	return r
}

func eventually(t *testing.T, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(5 * time.Millisecond)
	}
	t.Fatalf("超时未满足：%s", what)
}

func staticValue(v *atomic.Value) func() (string, error) {
	return func() (string, error) { return v.Load().(string), nil }
}

// U1：续约通道关闭（服务端租约没了）⇒ 重新注册，值是此刻的元数据。
func TestPeerRegistrarReregistersAfterLeaseLoss(t *testing.T) {
	b := newFakeRegBackend()
	var val atomic.Value
	val.Store("v1")
	r := newTestRegistrar(t, b, staticValue(&val))
	r.checkInterval = time.Hour // 关掉自查，只测「续约通道关闭 ⇒ 重新注册」这条路径（否则自查会掩盖它）
	if err := r.Start(context.Background()); err != nil {
		t.Fatal(err)
	}
	defer r.Stop(time.Second)

	_, first, _, _ := b.snapshot(testRegKey)
	val.Store("v2-leader") // 丢失期间元数据变了
	b.expireLease(first)

	eventually(t, "键以新租约重新出现且值为最新元数据", func() bool {
		ok, l, v, _ := b.snapshot(testRegKey)
		return ok && l != first && v == "v2-leader"
	})
	if r.restoredTotal.Load() != 1 {
		t.Fatalf("restoredTotal = %d, want 1", r.restoredTotal.Load())
	}
}

// U2：自查——键不在，或挂的不是当前租约 ⇒ 重新注册（KeepAlive 察觉不到的情况，例如 etcd 数据丢失）。
func TestPeerRegistrarSelfCheck(t *testing.T) {
	t.Run("键被删、续约仍正常", func(t *testing.T) {
		b := newFakeRegBackend()
		var val atomic.Value
		val.Store("v")
		r := newTestRegistrar(t, b, staticValue(&val))
		if err := r.Start(context.Background()); err != nil {
			t.Fatal(err)
		}
		defer r.Stop(time.Second)
		_ = b.Delete(context.Background(), testRegKey)
		eventually(t, "自查后键回来", func() bool { ok, _, _, _ := b.snapshot(testRegKey); return ok })
	})
	t.Run("键挂在别的租约上", func(t *testing.T) {
		b := newFakeRegBackend()
		var val atomic.Value
		val.Store("v")
		r := newTestRegistrar(t, b, staticValue(&val))
		if err := r.Start(context.Background()); err != nil {
			t.Fatal(err)
		}
		defer r.Stop(time.Second)
		cur := r.LeaseID()
		foreign, _ := b.Grant(context.Background(), 10)
		_ = b.Put(context.Background(), testRegKey, "other", foreign)
		eventually(t, "自查后键挂回本组件的新租约", func() bool {
			_, l, _, _ := b.snapshot(testRegKey)
			return l != foreign && l != cur && l == r.LeaseID()
		})
	})
}

// U3：串行化——同一时刻只有一个活着的续约，旧续约已停、旧租约已撤销；旧代数的触发被丢弃。
func TestPeerRegistrarSerializesAndDropsStaleTriggers(t *testing.T) {
	b := newFakeRegBackend()
	var val atomic.Value
	val.Store("v")
	r := newTestRegistrar(t, b, staticValue(&val))
	if err := r.Start(context.Background()); err != nil {
		t.Fatal(err)
	}
	defer r.Stop(time.Second)

	for i := 0; i < 5; i++ {
		gen := r.Generation()
		var wg sync.WaitGroup
		for j := 0; j < 10; j++ {
			wg.Add(1)
			go func() { defer wg.Done(); r.Trigger("test", gen) }()
		}
		wg.Wait()
		eventually(t, "代数前进", func() bool { return r.Generation() > gen })
	}
	eventually(t, "只剩一个活着的续约、一个租约", func() bool {
		_, _, _, leases := b.snapshot(testRegKey)
		return b.activeKA.Load() == 1 && leases == 1
	})

	grants := b.grants.Load()
	r.Trigger("stale", r.Generation()-1)
	time.Sleep(100 * time.Millisecond)
	if b.grants.Load() != grants {
		t.Fatalf("旧代数的触发不应引起重新注册：grants %d → %d", grants, b.grants.Load())
	}
}

// U4：关停——之后不会再注册回来；etcd 不可达时在超时内返回。
func TestPeerRegistrarStop(t *testing.T) {
	t.Run("关停与触发并发：关停后键不在、不再 Grant", func(t *testing.T) {
		b := newFakeRegBackend()
		var val atomic.Value
		val.Store("v")
		r := newTestRegistrar(t, b, staticValue(&val))
		if err := r.Start(context.Background()); err != nil {
			t.Fatal(err)
		}
		stop := make(chan struct{})
		go func() {
			for {
				select {
				case <-stop:
					return
				default:
					r.Trigger("race", r.Generation())
					r.MetadataChanged()
				}
			}
		}()
		time.Sleep(30 * time.Millisecond)
		r.Stop(time.Second)
		close(stop)
		time.Sleep(50 * time.Millisecond)
		grants := b.grants.Load()
		time.Sleep(100 * time.Millisecond)
		if ok, _, _, _ := b.snapshot(testRegKey); ok {
			t.Fatal("关停后注册键仍在")
		}
		if b.grants.Load() != grants {
			t.Fatal("关停后仍在 Grant 新租约")
		}
		if r.Healthy() {
			t.Fatal("关停后不应报告健康")
		}
	})
	t.Run("etcd 不可达：Stop 在超时内返回", func(t *testing.T) {
		b := newFakeRegBackend()
		var val atomic.Value
		val.Store("v")
		r := newTestRegistrar(t, b, staticValue(&val))
		if err := r.Start(context.Background()); err != nil {
			t.Fatal(err)
		}
		b.block.Store(true)
		start := time.Now()
		r.Stop(300 * time.Millisecond)
		if d := time.Since(start); d > 2*time.Second {
			t.Fatalf("Stop 用了 %v，应在超时内返回", d)
		}
	})
	t.Run("etcd 不可达时启动：重试直到恢复", func(t *testing.T) {
		b := newFakeRegBackend()
		b.failGrant.Store(3)
		var val atomic.Value
		val.Store("v")
		r := newTestRegistrar(t, b, staticValue(&val))
		if err := r.Start(context.Background()); err != nil {
			t.Fatal(err)
		}
		defer r.Stop(time.Second)
		if ok, _, _, _ := b.snapshot(testRegKey); !ok {
			t.Fatal("首次注册应在 Grant 恢复后完成")
		}
	})
}

// U5：元数据变化 ⇒ 用当前租约 Put；租约已不存在 ⇒ 重新注册；停止后是空操作。
func TestPeerRegistrarMetadataChanged(t *testing.T) {
	b := newFakeRegBackend()
	var val atomic.Value
	val.Store("follower")
	r := newTestRegistrar(t, b, staticValue(&val))
	if err := r.Start(context.Background()); err != nil {
		t.Fatal(err)
	}

	val.Store("leader")
	cur := r.LeaseID()
	r.MetadataChanged()
	eventually(t, "值更新、租约不变", func() bool {
		_, l, v, _ := b.snapshot(testRegKey)
		return v == "leader" && l == cur
	})

	// 服务端租约没了，但续约通道还没关（客户端尚未察觉）：更新时报 lease not found ⇒ 重新注册
	b.mu.Lock()
	delete(b.leases, cur)
	b.mu.Unlock()
	val.Store("leader2")
	r.MetadataChanged()
	eventually(t, "lease not found 后重新注册", func() bool {
		ok, l, v, _ := b.snapshot(testRegKey)
		return ok && l != cur && v == "leader2"
	})

	r.Stop(time.Second)
	puts := b.puts.Load()
	r.MetadataChanged()
	time.Sleep(50 * time.Millisecond)
	if b.puts.Load() != puts {
		t.Fatal("停止后 MetadataChanged 不应再写 etcd")
	}
}

// R1 的健康判据：刚注册（settle 内）、续约超过 TTL 未成功、未注册，都不健康。
func TestPeerRegistrarHealthy(t *testing.T) {
	b := newFakeRegBackend()
	var val atomic.Value
	val.Store("v")
	r := newTestRegistrar(t, b, staticValue(&val))
	now := time.Now()
	var nowNano atomic.Int64
	nowNano.Store(now.UnixNano())
	r.now = func() time.Time { return time.Unix(0, nowNano.Load()) }
	r.settle = 3 * time.Second
	if r.Healthy() {
		t.Fatal("未注册时不应健康")
	}
	if err := r.Start(context.Background()); err != nil {
		t.Fatal(err)
	}
	defer r.Stop(time.Second)
	if r.Healthy() {
		t.Fatal("settle 期内不应健康（其他节点可能还没看到本节点）")
	}
	nowNano.Add(int64(4 * time.Second))
	if !r.Healthy() {
		t.Fatal("settle 之后、续约正常时应健康")
	}
	nowNano.Add(int64(10 * time.Second)) // 距上次续约已超过 TTL
	if r.Healthy() {
		t.Fatal("续约超过 TTL 未成功时不应健康")
	}
}

// U6：watch 通道结束 / 被取消 / 出错时 consumeWatch 返回（交给外层重建）。
// 「先 Get、从 revision+1 开 watch，两者之间不漏事件」依赖真实 etcd，由集成场景验证。
func TestPeerConsumeWatchReturnsOnBreak(t *testing.T) {
	s := &LocalPeer{ctx: context.Background(), logger: zap.NewNop()}
	t.Run("通道关闭", func(t *testing.T) {
		ch := make(chan clientv3.WatchResponse)
		close(ch)
		if got := s.consumeWatch(ch); got != "channel_closed" {
			t.Fatalf("got %q", got)
		}
	})
	t.Run("被取消", func(t *testing.T) {
		ch := make(chan clientv3.WatchResponse, 1)
		ch <- clientv3.WatchResponse{Canceled: true}
		if got := s.consumeWatch(ch); got != "canceled" {
			t.Fatalf("got %q", got)
		}
	})
}

// ---------- R2：注册表延迟移除 ----------

func newTestPeerForRegistry(t *testing.T, self string) *LocalPeer {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	return &LocalPeer{
		ctx:                  ctx,
		logger:               zap.NewNop(),
		config:               NewPeerConfig(),
		members:              &MapOf[string, Endpoint]{},
		endpoint:             &fakeEndpoint{name: self},
		serviceRegistry:      kit.NewLocalServiceRegistry(ctx, zap.NewNop(), self),
		protojsonUnmarshaler: &protojson.UnmarshalOptions{DiscardUnknown: true},
		pendingRemoval:       map[string]time.Time{},
		memberlistMissing:    map[string]time.Time{},
	}
}

func nodeEntry(t *testing.T, name string, port uint32) string {
	t.Helper()
	b, err := protojson.Marshal(&pb.NodeMeta{Name: name, Role: kit.SERVICE_NAME, Ip: "10.0.0.1", Port: port})
	if err != nil {
		t.Fatal(err)
	}
	return string(b)
}

func registryNames(s *LocalPeer) map[string]bool {
	out := map[string]bool{}
	if svc, ok := s.serviceRegistry.Get(kit.SERVICE_NAME); ok {
		for _, c := range svc.GetClients() {
			out[c.Name()] = true
		}
	}
	return out
}

// U8：etcd 恢复瞬间条目残缺 ⇒ 仍在 memberlist 的节点宽限期内不移除；超过宽限期、或已不在 memberlist ⇒ 移除；
// 本节点自己永不移除；新节点立即加入。
func TestPeerRegistryDelayedRemoval(t *testing.T) {
	s := newTestPeerForRegistry(t, "A")
	for _, n := range []string{"B", "C"} {
		s.members.Store(n, &fakeEndpoint{name: n})
	}
	all := []string{nodeEntry(t, "A", 1), nodeEntry(t, "B", 2), nodeEntry(t, "C", 3), nodeEntry(t, "D", 4)}
	t0 := time.Now()
	s.applyServiceEntries(all, t0)
	if got := registryNames(s); len(got) != 4 {
		t.Fatalf("初始注册表 = %v", got)
	}

	// etcd 恢复瞬间：条目为空（连自己都没有）
	s.applyServiceEntries(nil, t0.Add(time.Second))
	got := registryNames(s)
	if !got["A"] {
		t.Fatal("本节点自己不得被移除")
	}
	if !got["B"] || !got["C"] {
		t.Fatalf("仍在 memberlist 的 B、C 宽限期内不得移除：%v", got)
	}
	if got["D"] {
		t.Fatal("D 不在 memberlist，应立即移除")
	}

	// 宽限期内 B 回来了：取消待移除
	s.applyServiceEntries([]string{nodeEntry(t, "B", 2)}, t0.Add(10*time.Second))
	s.applyServiceEntries([]string{nodeEntry(t, "B", 2)}, t0.Add(32*time.Second))
	got = registryNames(s)
	if !got["B"] {
		t.Fatal("B 已重新注册，不应被移除")
	}
	if got["C"] {
		t.Fatal("C 持续缺席超过宽限期，应移除")
	}

	// 新节点立即加入
	s.applyServiceEntries([]string{nodeEntry(t, "B", 2), nodeEntry(t, "E", 5)}, t0.Add(33*time.Second))
	if !registryNames(s)["E"] {
		t.Fatal("新出现的节点应立即加入")
	}
}

// ---------- ⑤：分裂合回的节点选择、合回后重载榜单缓存 ----------

func TestPeerMemberlistMissingPeersDebounced(t *testing.T) {
	s := newTestPeerForRegistry(t, "A")
	s.members.Store("B", &fakeEndpoint{name: "B"})
	s.applyServiceEntries([]string{nodeEntry(t, "A", 1), nodeEntry(t, "B", 2), nodeEntry(t, "C", 3)}, time.Now())

	t0 := time.Now()
	if names, _ := s.memberlistMissingPeers(t0); len(names) != 0 {
		t.Fatalf("首次发现不应立刻 join（可能只是节点正在下线）：%v", names)
	}
	if names, _ := s.memberlistMissingPeers(t0.Add(10 * time.Second)); len(names) != 0 {
		t.Fatalf("不足 %v 不应 join：%v", memberlistRejoinAfter, names)
	}
	names, addrs := s.memberlistMissingPeers(t0.Add(31 * time.Second))
	if len(names) != 1 || names[0] != "C" || len(addrs) != 1 {
		t.Fatalf("应只选出 C：names=%v addrs=%v", names, addrs)
	}
	// C 出现在 memberlist 后不再被选中，记录被清理
	s.members.Store("C", &fakeEndpoint{name: "C"})
	if names, _ := s.memberlistMissingPeers(t0.Add(40 * time.Second)); len(names) != 0 {
		t.Fatalf("C 已在 memberlist：%v", names)
	}
	if len(s.memberlistMissing) != 0 {
		t.Fatalf("记录应清空：%v", s.memberlistMissing)
	}
}

type countingLeaderboardCache struct {
	LeaderboardCache
	refreshed atomic.Int64
}

func (c *countingLeaderboardCache) RefreshAllLeaderboards(ctx context.Context) error {
	c.refreshed.Add(1)
	return nil
}

type countingScheduler struct {
	LeaderboardScheduler
	updated atomic.Int64
}

func (s *countingScheduler) Update() { s.updated.Add(1) }

func TestPeerOnClusterMergedReloadsLeaderboards(t *testing.T) {
	cache := &countingLeaderboardCache{}
	sched := &countingScheduler{}
	s := &LocalPeer{ctx: context.Background(), logger: zap.NewNop(), leaderboardCache: cache, leaderboardScheduler: sched}
	s.onClusterMerged()
	if cache.refreshed.Load() != 1 || sched.updated.Load() != 1 {
		t.Fatalf("合回后应从 DB 重载榜单缓存并让调度器重算：refresh=%d update=%d", cache.refreshed.Load(), sched.updated.Load())
	}
}

// ⑧：本节点同时在 members 里时不能被算两次（集成 I1 发现：误报「成员集合不一致」）。
func TestPeerMembershipSetsNoDoubleSelf(t *testing.T) {
	s := newTestPeerForRegistry(t, "A")
	for _, n := range []string{"A", "B"} {
		s.members.Store(n, &fakeEndpoint{name: n})
	}
	s.applyServiceEntries([]string{nodeEntry(t, "A", 1), nodeEntry(t, "B", 2)}, time.Now())
	reg, gos := s.membershipSets()
	if !equalStrings(reg, gos) || len(gos) != 2 {
		t.Fatalf("registry=%v memberlist=%v，应相等且各 2 个", reg, gos)
	}
	s.members.Delete("B")
	if reg, gos := s.membershipSets(); equalStrings(reg, gos) {
		t.Fatalf("B 不在 memberlist 时应不相等：%v vs %v", reg, gos)
	}
}
