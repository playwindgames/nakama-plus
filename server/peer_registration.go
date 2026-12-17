// Copyright 2026 Playwind. Patch layer L14 (etcd registration self-heal).
//
// playwind L14：etcd 服务注册自愈。
//
// 原实现（vendor nakama-kit EtcdClientV3.Register）只在启动时注册一次：租约一旦丢失
// （etcd 断网 / 卡住几秒即可触发，实测），本节点的注册键永久消失，之后重启的节点只能
// 看到自己 ⇒ 集群分裂；etcd 恢复瞬间各节点注册表被清空 ⇒ 排行榜回调全集群 fail-closed。
// 本文件在 server 侧自管注册：租约丢失后自动重新注册，并向调度器报告「本节点注册是否健康」
// （R1：不健康就不执行回调，避免与已把本节点移出哈希环的其他节点重复执行）。
//
// 不改 vendor：kit 的 Register 每次都会关掉 watcher（会掐断服务发现），且用 client 级
// lessor（与 leader session、PeerCacher 共用，不能随手 Close）。
package server

import (
	"context"
	"errors"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"go.etcd.io/etcd/api/v3/v3rpc/rpctypes"
	clientv3 "go.etcd.io/etcd/client/v3"
	"go.uber.org/zap"
)

const (
	registrationTTLSec        = 10 // 与原 kit 实现相同
	registrationOpTimeout     = 3 * time.Second
	registrationCheckInterval = 5 * time.Second
	registrationSettle        = 3 * time.Second // 注册成功后多久才算健康：等其他节点经 watch 看到本节点
	registrationBackoffMin    = time.Second
	registrationBackoffMax    = 5 * time.Second
)

// registrationBackend 是注册组件对 etcd 的最小依赖，单测用假实现。
type registrationBackend interface {
	Grant(ctx context.Context, ttlSec int64) (int64, error)
	Put(ctx context.Context, key, value string, leaseID int64) error
	KeepAlive(ctx context.Context, leaseID int64) (<-chan *clientv3.LeaseKeepAliveResponse, error)
	Revoke(ctx context.Context, leaseID int64) error
	// GetLease 返回 key 是否存在、以及它挂在哪个租约上。
	GetLease(ctx context.Context, key string) (bool, int64, error)
	Delete(ctx context.Context, key string) error
	Close() error
}

// etcdRegistrationBackend 用独立的 lessor（clientv3.NewLease），关闭时不影响共用同一 client 的
// leader session 与 PeerCacher。
type etcdRegistrationBackend struct {
	lease clientv3.Lease
	kv    clientv3.KV
}

func newEtcdRegistrationBackend(cli *clientv3.Client) *etcdRegistrationBackend {
	return &etcdRegistrationBackend{lease: clientv3.NewLease(cli), kv: clientv3.NewKV(cli)}
}

func (b *etcdRegistrationBackend) Grant(ctx context.Context, ttlSec int64) (int64, error) {
	resp, err := b.lease.Grant(ctx, ttlSec)
	if err != nil {
		return 0, err
	}
	return int64(resp.ID), nil
}

func (b *etcdRegistrationBackend) Put(ctx context.Context, key, value string, leaseID int64) error {
	_, err := b.kv.Put(ctx, key, value, clientv3.WithLease(clientv3.LeaseID(leaseID)))
	return err
}

func (b *etcdRegistrationBackend) KeepAlive(ctx context.Context, leaseID int64) (<-chan *clientv3.LeaseKeepAliveResponse, error) {
	// WithRequireLeader：etcd 多成员集群时，连到失去 leader 的成员不会一直静默。
	return b.lease.KeepAlive(clientv3.WithRequireLeader(ctx), clientv3.LeaseID(leaseID))
}

func (b *etcdRegistrationBackend) Revoke(ctx context.Context, leaseID int64) error {
	_, err := b.lease.Revoke(ctx, clientv3.LeaseID(leaseID))
	return err
}

func (b *etcdRegistrationBackend) GetLease(ctx context.Context, key string) (bool, int64, error) {
	resp, err := b.kv.Get(ctx, key)
	if err != nil {
		return false, 0, err
	}
	if len(resp.Kvs) == 0 {
		return false, 0, nil
	}
	return true, resp.Kvs[0].Lease, nil
}

func (b *etcdRegistrationBackend) Delete(ctx context.Context, key string) error {
	_, err := b.kv.Delete(ctx, key)
	return err
}

func (b *etcdRegistrationBackend) Close() error { return b.lease.Close() }

func isLeaseNotFound(err error) bool {
	if err == nil {
		return false
	}
	return errors.Is(err, rpctypes.ErrLeaseNotFound) || strings.Contains(err.Error(), "requested lease not found")
}

type registrationTrigger struct {
	gen    uint64 // 触发方看到的注册代数；早于当前代数的触发直接丢弃（避免刚注册完又来一轮）
	reason string
}

// peerRegistrar 串行处理所有（重新）注册：只有 run 这一个 goroutine 会改租约。
type peerRegistrar struct {
	logger  *zap.Logger
	backend registrationBackend
	key     string
	value   func() (string, error)

	ttlSec        int64
	opTimeout     time.Duration
	checkInterval time.Duration
	settle        time.Duration
	backoffMin    time.Duration
	backoffMax    time.Duration
	now           func() time.Time

	ctx    context.Context
	cancel context.CancelFunc
	done   chan struct{}

	triggerCh chan registrationTrigger
	updateCh  chan struct{}
	kickCh    chan struct{}

	mu       sync.Mutex
	gen      uint64
	leaseID  int64
	kaCancel context.CancelFunc
	started  bool
	stopped  atomic.Bool

	lastRenew     atomic.Int64 // unix nano；最近一次续约成功（或注册成功）的时刻
	registeredAt  atomic.Int64 // unix nano；0 = 当前没有有效注册
	restoredTotal atomic.Int64
}

func newPeerRegistrar(logger *zap.Logger, backend registrationBackend, key string, value func() (string, error)) *peerRegistrar {
	return &peerRegistrar{
		logger:        logger,
		backend:       backend,
		key:           key,
		value:         value,
		ttlSec:        registrationTTLSec,
		opTimeout:     registrationOpTimeout,
		checkInterval: registrationCheckInterval,
		settle:        registrationSettle,
		backoffMin:    registrationBackoffMin,
		backoffMax:    registrationBackoffMax,
		now:           time.Now,
		done:          make(chan struct{}),
		triggerCh:     make(chan registrationTrigger, 16),
		updateCh:      make(chan struct{}, 1),
		kickCh:        make(chan struct{}, 1),
	}
}

// Start 同步完成首次注册（失败按退避重试、每次记 Warn，直到成功或 ctx 结束），再启动后台循环。
// etcd 不可用时启动会阻塞在这里——与原行为一致，但不再无日志地无限期卡住。
func (r *peerRegistrar) Start(ctx context.Context) error {
	r.mu.Lock()
	if r.started {
		r.mu.Unlock()
		return errors.New("registrar already started")
	}
	r.started = true
	r.ctx, r.cancel = context.WithCancel(ctx)
	r.mu.Unlock()

	if !r.registerWithRetry("startup") {
		close(r.done)
		return r.ctx.Err()
	}
	go r.run()
	return nil
}

// Healthy：本节点的注册此刻是否可信。R1 用它决定本节点能否执行排行榜回调。
//   - 有有效注册，且注册成功已超过 settle（其他节点已经通过 watch 看到本节点）；
//   - 最近一次续约在 TTL 以内（etcd 中断时，续约停了 TTL 之久，其他节点很快会把本节点视为消失）。
func (r *peerRegistrar) Healthy() bool {
	if r.stopped.Load() {
		return false
	}
	reg := r.registeredAt.Load()
	if reg == 0 {
		return false
	}
	now := r.now().UnixNano()
	if now-reg < int64(r.settle) {
		return false
	}
	return now-r.lastRenew.Load() < r.ttlSec*int64(time.Second)
}

func (r *peerRegistrar) Generation() uint64 {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.gen
}

func (r *peerRegistrar) LeaseID() int64 {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.leaseID
}

// Trigger 请求重新注册。gen 是调用方观察时的代数；注册组件已停止时是空操作。
func (r *peerRegistrar) Trigger(reason string, gen uint64) {
	if r.stopped.Load() {
		return
	}
	select {
	case r.triggerCh <- registrationTrigger{gen: gen, reason: reason}:
	default: // 队列满说明已有足够多的触发在排队
	}
}

// MetadataChanged：元数据（如 leader 标记）变了，用当前租约重写注册值。非阻塞；停止后是空操作。
func (r *peerRegistrar) MetadataChanged() {
	if r.stopped.Load() {
		return
	}
	select {
	case r.updateCh <- struct{}{}:
	default:
	}
}

// Kick：etcd 刚恢复可达（例如 watch 重建成功），正在退避的重新注册立即重试。
func (r *peerRegistrar) Kick() {
	if r.stopped.Load() {
		return
	}
	select {
	case r.kickCh <- struct{}{}:
	default:
	}
}

// Stop 先停循环（保证之后不会再注册回来），再在 timeout 内删除注册键、撤销租约。
// etcd 不可达时最多等 timeout，不阻塞关停。
func (r *peerRegistrar) Stop(timeout time.Duration) {
	if !r.stopped.CompareAndSwap(false, true) {
		return
	}
	r.mu.Lock()
	cancel := r.cancel
	r.mu.Unlock()
	if cancel == nil {
		return
	}
	cancel()
	select {
	case <-r.done:
	case <-time.After(timeout):
		r.logger.Warn("etcd registrar loop did not stop in time")
	}

	r.mu.Lock()
	leaseID := r.leaseID
	kaCancel := r.kaCancel
	r.leaseID, r.kaCancel = 0, nil
	r.mu.Unlock()
	r.registeredAt.Store(0)
	if kaCancel != nil {
		kaCancel()
	}

	ctx, c := context.WithTimeout(context.Background(), timeout)
	defer c()
	if err := r.backend.Delete(ctx, r.key); err != nil {
		r.logger.Warn("Failed to delete etcd registration on shutdown", zap.Error(err))
	}
	if leaseID != 0 {
		if err := r.backend.Revoke(ctx, leaseID); err != nil {
			r.logger.Debug("Failed to revoke etcd lease on shutdown", zap.Error(err))
		}
	}
	_ = r.backend.Close()
}

func (r *peerRegistrar) run() {
	defer close(r.done)
	ticker := time.NewTicker(r.checkInterval)
	defer ticker.Stop()
	for {
		select {
		case <-r.ctx.Done():
			return
		case t := <-r.triggerCh:
			if t.gen < r.Generation() {
				continue // 触发方看到的是旧注册，之后已经重新注册过
			}
			r.registerWithRetry(t.reason)
		case <-r.updateCh:
			r.putCurrent()
		case <-ticker.C:
			r.selfCheck()
		case <-r.kickCh:
			// 没有正在进行的重新注册时，Kick 没有意义
		}
	}
}

func (r *peerRegistrar) opCtx() (context.Context, context.CancelFunc) {
	return context.WithTimeout(r.ctx, r.opTimeout)
}

// registerWithRetry 只在 run（或 Start）里调用。返回 false 表示 ctx 已结束。
func (r *peerRegistrar) registerWithRetry(reason string) bool {
	lostAt := r.now()
	r.registeredAt.Store(0)
	if reason != "startup" {
		r.logger.Warn("etcd registration lost, re-registering", zap.String("reason", reason), zap.String("key", r.key))
	}
	backoff := r.backoffMin
	for attempt := 1; ; attempt++ {
		err := r.registerOnce()
		if err == nil {
			if reason != "startup" {
				r.restoredTotal.Add(1)
				r.logger.Info("etcd registration restored", zap.String("reason", reason), zap.Int("attempts", attempt),
					zap.Duration("took", r.now().Sub(lostAt)), zap.Int64("lease", r.LeaseID()))
			}
			return true
		}
		r.logger.Warn("etcd registration attempt failed", zap.String("reason", reason), zap.Int("attempt", attempt), zap.Error(err))
		select {
		case <-r.ctx.Done():
			return false
		case <-r.kickCh:
			backoff = r.backoffMin
		case <-time.After(backoff):
			backoff *= 2
			if backoff > r.backoffMax {
				backoff = r.backoffMax
			}
		}
	}
}

// registerOnce：Grant 新租约 → Put（此刻的元数据）→ KeepAlive → 切换 → 停掉旧续约并尽力撤销旧租约。
// Put 带新租约后键已挂到新租约上，旧租约过期或被撤销都不会删它。
func (r *peerRegistrar) registerOnce() error {
	ctx, cancel := r.opCtx()
	id, err := r.backend.Grant(ctx, r.ttlSec)
	cancel()
	if err != nil {
		return err
	}
	revokeNew := func() {
		c, cc := r.opCtx()
		_ = r.backend.Revoke(c, id)
		cc()
	}

	value, err := r.value()
	if err != nil {
		revokeNew()
		return err
	}
	ctx, cancel = r.opCtx()
	err = r.backend.Put(ctx, r.key, value, id)
	cancel()
	if err != nil {
		revokeNew()
		return err
	}

	kaCtx, kaCancel := context.WithCancel(r.ctx)
	ch, err := r.backend.KeepAlive(kaCtx, id)
	if err != nil {
		kaCancel()
		revokeNew()
		return err
	}

	r.mu.Lock()
	oldID, oldCancel := r.leaseID, r.kaCancel
	r.leaseID, r.kaCancel = id, kaCancel
	r.gen++
	gen := r.gen
	r.mu.Unlock()

	// 旧续约必须停掉：「仅客户端判超时、服务端租约还活着」时，不停就会把旧租约一直续下去。
	if oldCancel != nil {
		oldCancel()
	}
	if oldID != 0 && oldID != id {
		c, cc := r.opCtx()
		if err := r.backend.Revoke(c, oldID); err != nil {
			r.logger.Debug("Failed to revoke old etcd lease", zap.Int64("lease", oldID), zap.Error(err))
		}
		cc()
	}

	now := r.now().UnixNano()
	r.lastRenew.Store(now)
	r.registeredAt.Store(now)
	go r.watchKeepAlive(ch, gen)
	return nil
}

// watchKeepAlive 记录续约时刻；通道关闭（客户端判超时，或服务端回复租约不存在）就请求重新注册。
func (r *peerRegistrar) watchKeepAlive(ch <-chan *clientv3.LeaseKeepAliveResponse, gen uint64) {
	for resp := range ch {
		if resp != nil && resp.TTL > 0 {
			r.lastRenew.Store(r.now().UnixNano())
		}
	}
	if r.ctx.Err() != nil || gen != r.Generation() {
		return // 关停，或这是被替换掉的旧租约
	}
	r.registeredAt.Store(0)
	r.Trigger("keepalive_closed", gen)
}

// putCurrent 用当前租约重写注册值（元数据变化）。租约已不存在就重新注册。
func (r *peerRegistrar) putCurrent() {
	r.mu.Lock()
	id, gen := r.leaseID, r.gen
	r.mu.Unlock()
	if id == 0 {
		return
	}
	value, err := r.value()
	if err != nil {
		r.logger.Warn("Failed to marshal registration value", zap.Error(err))
		return
	}
	ctx, cancel := r.opCtx()
	err = r.backend.Put(ctx, r.key, value, id)
	cancel()
	if err == nil {
		return
	}
	if isLeaseNotFound(err) {
		r.registerWithRetry("lease_not_found_on_update")
		return
	}
	r.logger.Warn("Failed to update etcd registration", zap.Uint64("gen", gen), zap.Error(err))
}

// selfCheck：键不在，或挂的不是当前租约（例如 etcd 数据丢失后被别处写过）⇒ 重新注册。
// etcd 不可达时什么都不做，交给续约超时。
func (r *peerRegistrar) selfCheck() {
	r.mu.Lock()
	id := r.leaseID
	r.mu.Unlock()
	ctx, cancel := r.opCtx()
	found, lease, err := r.backend.GetLease(ctx, r.key)
	cancel()
	if err != nil {
		r.logger.Debug("etcd registration self-check failed", zap.Error(err))
		return
	}
	if !found {
		r.registerWithRetry("self_check_missing")
		return
	}
	if lease != id {
		r.registerWithRetry("self_check_foreign_lease")
	}
}
