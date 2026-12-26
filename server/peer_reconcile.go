// Copyright 2026 Playwind. Patch layer L14 (etcd registration self-heal).
//
// playwind L14：集群定期对账。
//   - R2：宽限期到期的移除要在没有 watch 事件时也能生效 ⇒ 定期重读 etcd 条目；
//   - ⑤ 分裂合回：在注册表里、却持续不在 memberlist 存活成员里的节点 ⇒ memberlist.Join 它，
//     合回后从 DB 重载榜单缓存（分裂期间只靠 binary log 同步的建榜 / 删榜，合回后补不回来）；
//   - 补上本节点缺的榜（L17，leaderboard_cache_sync.go）；
//   - ⑧ 观测：两套成员集合不一致持续超过阈值记 Warn，并上报 gauge。
package server

import (
	"runtime/debug"
	"sort"
	"time"

	"github.com/doublemo/nakama-kit/kit"
	"go.uber.org/zap"
)

const (
	defaultRegistryRemovalGrace = 30 * time.Second
	clusterReconcileInterval    = 5 * time.Second
	memberlistRejoinAfter       = 30 * time.Second
	membershipMismatchWarnAfter = 60 * time.Second
)

func (s *LocalPeer) processClusterReconcile() {
	defer func() {
		if r := recover(); r != nil {
			s.logger.Error("Recovered from panic in processClusterReconcile", zap.Any("error", r), zap.String("debug", string(debug.Stack())))
		}
	}()
	ticker := time.NewTicker(clusterReconcileInterval)
	defer ticker.Stop()
	var lastWarn time.Time
	for {
		select {
		case <-s.ctx.Done():
			return
		case <-ticker.C:
			now := time.Now()
			if _, err := s.syncServices(); err != nil {
				// etcd 不可达：不动注册表（宽限期也不推进移除，因为读不到条目）
				s.logger.Debug("cluster reconcile: etcd unavailable", zap.Error(err))
			}
			if names, addrs := s.memberlistMissingPeers(now); len(addrs) > 0 {
				s.rejoinMemberlist(names, addrs)
			}
			s.syncLeaderboards()
			lastWarn = s.reportMembership(now, lastWarn)

		case <-s.leaderboardSyncCh:
			s.syncLeaderboards()
		}
	}
}

// memberlistMissingPeers 返回在注册表里、但持续 memberlistRejoinAfter 以上不在 memberlist 的节点。
// 只在对账 goroutine 里调用。
func (s *LocalPeer) memberlistMissingPeers(now time.Time) ([]string, []string) {
	svc, ok := s.serviceRegistry.Get(kit.SERVICE_NAME)
	if !ok {
		clear(s.memberlistMissing)
		return nil, nil
	}
	current := make(map[string]bool)
	names := make([]string, 0)
	addrs := make([]string, 0)
	for _, c := range svc.GetClients() {
		name := c.Name()
		if name == s.endpoint.Name() {
			continue
		}
		if _, ok := s.members.Load(name); ok {
			continue
		}
		current[name] = true
		first, seen := s.memberlistMissing[name]
		if !seen {
			s.memberlistMissing[name] = now
			continue
		}
		if now.Sub(first) >= memberlistRejoinAfter {
			names = append(names, name)
			addrs = append(addrs, c.Addr())
		}
	}
	for k := range s.memberlistMissing {
		if !current[k] {
			delete(s.memberlistMissing, k)
		}
	}
	return names, addrs
}

// rejoinMemberlist：与节点启动时 Join 做的事相同（memberlist join + push/pull → L11 合并在线记录）。
func (s *LocalPeer) rejoinMemberlist(names, addrs []string) {
	s.logger.Warn("Cluster split detected: members in registry but not in memberlist, rejoining",
		zap.Strings("nodes", names), zap.Strings("addrs", addrs))
	n, err := s.memberlist.Join(addrs)
	if err != nil {
		s.logger.Warn("Failed to rejoin cluster members", zap.Strings("nodes", names), zap.Error(err))
		return
	}
	s.logger.Warn("Rejoined cluster members (split healed)", zap.Strings("nodes", names), zap.Int("contacted", n))
	for _, name := range names {
		delete(s.memberlistMissing, name)
	}
	s.onClusterMerged()
}

// onClusterMerged：分裂期间另一侧建 / 删的榜只经 binary log 同步，合回后不会重发 ⇒ 从 DB 重载榜单缓存，
// 再让调度器重算。重载期间若恰好有本节点建榜，可能被重载覆盖，由下一轮 syncLeaderboards 补回（L17）。
func (s *LocalPeer) onClusterMerged() {
	if s.leaderboardCache == nil {
		return
	}
	if err := s.leaderboardCache.RefreshAllLeaderboards(s.ctx); err != nil {
		s.logger.Warn("Failed to reload leaderboard cache after cluster merge", zap.Error(err))
		return
	}
	if s.leaderboardScheduler != nil {
		s.leaderboardScheduler.Update()
	}
	s.logger.Info("Reloaded leaderboard cache after cluster merge")
}

// reportMembership：⑧。比较注册表与 memberlist 的成员**集合**；不一致持续超过阈值，每分钟记一次 Warn。
func (s *LocalPeer) reportMembership(now, lastWarn time.Time) time.Time {
	registry, gossip := s.membershipSets()

	if s.metrics != nil {
		healthy := 0.0
		if s.RegistrationHealthy() {
			healthy = 1
		}
		s.metrics.CustomGauge("cluster_registry_nodes", nil, float64(len(registry)))
		s.metrics.CustomGauge("cluster_memberlist_nodes", nil, float64(len(gossip)))
		s.metrics.CustomGauge("cluster_registration_healthy", nil, healthy)
		if s.registrar != nil {
			s.metrics.CustomGauge("cluster_registration_restored_total", nil, float64(s.registrar.restoredTotal.Load()))
		}
	}

	if equalStrings(registry, gossip) {
		s.membershipMismatchAt = time.Time{}
		return lastWarn
	}
	if s.membershipMismatchAt.IsZero() {
		s.membershipMismatchAt = now
		return lastWarn
	}
	if now.Sub(s.membershipMismatchAt) >= membershipMismatchWarnAfter && now.Sub(lastWarn) >= time.Minute {
		s.logger.Warn("Cluster membership mismatch between etcd registry and memberlist",
			zap.Strings("registry", registry), zap.Strings("memberlist", gossip),
			zap.Duration("for", now.Sub(s.membershipMismatchAt)))
		return now
	}
	return lastWarn
}

// membershipSets 返回排序、去重后的两套成员名。s.members 已含本节点（启动时 Store 自己），这里按集合处理，
// 不能再额外加一次本节点。
func (s *LocalPeer) membershipSets() ([]string, []string) {
	reg := map[string]struct{}{}
	if svc, ok := s.serviceRegistry.Get(kit.SERVICE_NAME); ok {
		for _, c := range svc.GetClients() {
			reg[c.Name()] = struct{}{}
		}
	}
	gos := map[string]struct{}{s.endpoint.Name(): {}}
	s.members.Range(func(name string, _ Endpoint) bool {
		gos[name] = struct{}{}
		return true
	})
	return sortedKeys(reg), sortedKeys(gos)
}

func sortedKeys(m map[string]struct{}) []string {
	out := make([]string, 0, len(m))
	for k := range m {
		out = append(out, k)
	}
	sort.Strings(out)
	return out
}

func equalStrings(a, b []string) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}
