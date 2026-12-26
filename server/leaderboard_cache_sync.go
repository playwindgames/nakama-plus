// Copyright 2026 Playwind. Patch layer L17 (leaderboard cache sync).
//
// playwind L17：按数据库补上本节点缺的榜。
//
// 榜单缓存只在启动时整份读库，之后全靠建榜消息（binary log）。消息没生效的情况有三种：
//   - 乱序：同一节点的所有消息共用一个版本号，后发的先到（或全量同步先推进了版本号），先发的建榜就被跳过；
//   - 空档：节点先读库、后加入集群，这中间别的节点建的榜收不到；
//   - 发送或接收队列满，消息被丢弃。
//
// 全量同步（LocalState）不含榜，所以缺了不会自己恢复：连到这台的玩家上分 404；
// 若这台恰好负责该榜的回调，到点不结算，也不报错。
package server

import (
	"context"
	"runtime/debug"
	"sort"
	"time"

	"go.uber.org/zap"
)

const (
	// 建榜时间是事务开始的时刻，提交可能稍晚：每次往回多查这么久，避免漏掉当时还没提交的榜。
	leaderboardSyncOverlap = time.Minute
	leaderboardSyncTimeout = 5 * time.Second
	leaderboardSyncLogIDs  = 10
)

// SyncMissing 查出最近新建的榜，本节点没有的补进缓存。
// added 是补进来的榜；fresh 是第一次在库里看到的榜数，不为 0 时调用方要让调度器重算。
//
// 只补缺的，不覆盖、不删除。不能直接用 RefreshAllLeaderboards：它先读库再整份替换内存，
// 读完到替换之间本节点新建的榜会被换掉，而补榜恰好发生在密集建榜的时候。
//
// 起点取自库里的 create_time（由数据库的 now() 写入），不用本机时钟，节点之间时钟不一致不会漏。
// 只有数据库自己的时钟往回跳超过 leaderboardSyncOverlap（例如切到时钟慢的备库）才会漏，直到时间追上来。
//
// 已知取舍：查询和放进缓存之间恰好有人删了这张榜，会把它补回内存。后果同丢失的删榜消息：重启即清，不影响库。
func (l *LocalLeaderboardCache) SyncMissing(ctx context.Context) (added []string, fresh int, err error) {
	l.syncMu.Lock()
	defer l.syncMu.Unlock()

	l.RLock()
	from := l.syncFrom
	l.RUnlock()

	query := "SELECT " + leaderboardCacheColumns + " FROM leaderboard"
	params := make([]interface{}, 0, 1)
	if !from.IsZero() {
		query += " WHERE create_time > $1"
		params = append(params, from.Add(-leaderboardSyncOverlap))
	}
	rows, err := l.db.QueryContext(ctx, query, params...)
	if err != nil {
		return nil, 0, err
	}
	defer rows.Close()

	found := make([]*Leaderboard, 0)
	seen := make(map[string]struct{})
	latest := from
	for rows.Next() {
		leaderboard, createTime, err := scanLeaderboardCacheRow(rows)
		if err != nil {
			return nil, 0, err
		}
		found = append(found, leaderboard)
		seen[leaderboard.Id] = struct{}{}
		if createTime.After(latest) {
			latest = createTime
		}
		if _, ok := l.syncSeen[leaderboard.Id]; !ok {
			fresh++
		}
	}
	if err := rows.Err(); err != nil {
		// 没读全：不推进起点，下一轮从原处重查。
		return nil, 0, err
	}

	l.Lock()
	defer l.Unlock()
	tournaments := false
	for _, leaderboard := range found {
		if _, ok := l.leaderboards[leaderboard.Id]; ok {
			continue
		}
		l.leaderboards[leaderboard.Id] = leaderboard
		l.allList = append(l.allList, leaderboard)
		if leaderboard.IsTournament() {
			l.tournamentList = append(l.tournamentList, leaderboard)
			tournaments = true
		} else {
			l.leaderboardList = append(l.leaderboardList, leaderboard)
		}
		added = append(added, leaderboard.Id)
	}
	if tournaments {
		sort.Sort(OrderedTournaments(l.tournamentList))
	}
	l.syncFrom = latest
	l.syncSeen = seen

	return added, fresh, nil
}

// wakeLeaderboardSync 让对账循环马上补一次；已经有一次在等就不重复排。
func (s *LocalPeer) wakeLeaderboardSync() {
	select {
	case s.leaderboardSyncCh <- struct{}{}:
	default:
	}
}

// syncLeaderboards 只在对账 goroutine 里调用（onClusterMerged 的整份重读也在这个 goroutine，两者不会交错）。
func (s *LocalPeer) syncLeaderboards() {
	if s.leaderboardCache == nil {
		return
	}
	defer func() {
		// 单独接住：循环外层的 recover 只能让 goroutine 不崩进程，接住后循环就退出了，集群对账会停到重启
		if r := recover(); r != nil {
			s.logger.Error("Recovered from panic in syncLeaderboards", zap.Any("error", r), zap.String("debug", string(debug.Stack())))
		}
	}()
	ctx, cancel := context.WithTimeout(s.ctx, leaderboardSyncTimeout)
	defer cancel() // 限时：数据库卡住时不能拖住同一循环里的注册表对账
	added, fresh, err := s.leaderboardCache.SyncMissing(ctx)
	if err != nil {
		s.logger.Warn("Failed to sync leaderboards from database, will retry", zap.Error(err))
		return
	}
	// 看 fresh 而不是 added：补榜可能抢在本节点建榜的「写库」和「放进缓存」之间，
	// 那次建榜会以为榜早就有了（created=false），谁都不去重算。一次补多张也只重算一次。
	if (fresh > 0 || len(added) > 0) && s.leaderboardScheduler != nil {
		s.leaderboardScheduler.Update()
	}
	if len(added) > 0 {
		s.logger.Warn("Added leaderboards missing from local cache",
			zap.Int("count", len(added)), zap.Strings("ids", added[:min(len(added), leaderboardSyncLogIDs)]))
	}
}
