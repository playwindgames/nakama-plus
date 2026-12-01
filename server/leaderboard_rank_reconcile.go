// Copyright 2026 Playwind. Patch layer L13 (rank cache reconcile).
//
// 排名缓存对账（评估 U6）。
//
// 背景：每个节点的排名缓存启动时从 DB 全量加载，之后只靠 binary log 增量同步。增量会丢（发送队列满 U8、
// 接收端按版本去重 U1），全量同步又不包含排名 ⇒ 非写入节点的缓存缺条目、名次错，直到重启。
//
// 做法：每隔 rank_cache_reconcile_interval_sec 秒，把开启排名的榜从 DB 重读一遍，用 DB 的 num_score 作为
// generation 修补本节点缓存：
//   - 缓存没有 → 插入
//   - DB 的 generation 更新 → 替换
//   - 缓存的 generation 不小于 DB → 不动（Insert 本来的规则；DB 读取之后才到的写入不会被回退）
// 不做删除：缓存有、DB 没有的条目不处理（删除走原有路径；对账不承担这类风险）。
// 已知限制：记录删除后重建时 num_score 从 1 重新开始，缓存里的旧条目 generation 更大，对账修不了；计入 cacheAhead。
package server

import (
	"context"
	"database/sql"
	"fmt"
	"math/rand"
	"time"

	"github.com/doublemo/nakama-plus/v3/internal/skiplist"
	"github.com/gofrs/uuid/v5"
	"go.uber.org/zap"
)

// RankRecord 是对账用的一条 DB 记录。
type RankRecord struct {
	OwnerID  uuid.UUID
	Score    int64
	Subscore int64
	NumScore int32
}

// currentLeaderboardExpiry 计算榜单当前周期的 expiry（与写入路径 calculateTournamentDeadlines 一致；
// 原样抽自 leaderboardCacheInitWorker）。0 表示不过期。
func currentLeaderboardExpiry(leaderboard *Leaderboard, now time.Time) int64 {
	var expiryUnix int64
	if leaderboard.ResetSchedule != nil {
		expiryUnix = leaderboard.ResetSchedule.Next(now).UTC().Unix()
		if leaderboard.EndTime > 0 && expiryUnix > leaderboard.EndTime {
			expiryUnix = leaderboard.EndTime
		}
	} else {
		expiryUnix = leaderboard.EndTime
	}
	return expiryUnix
}

// Reconcile 用 DB 记录修补一张榜（一个周期）的缓存。返回 插入数、替换数、缓存比 DB 新的条数。
func (l *LocalLeaderboardRankCache) Reconcile(leaderboardId string, sortOrder int, expiryUnix int64, records []RankRecord, enableRanks bool) (inserted, updated, cacheAhead int) {
	if l.blacklistAll || !enableRanks {
		return 0, 0, 0
	}
	if _, ok := l.blacklistIds[leaderboardId]; ok {
		return 0, 0, 0
	}

	key := LeaderboardWithExpiry{LeaderboardId: leaderboardId, Expiry: expiryUnix}
	l.Lock()
	rankCache, ok := l.cache[key]
	if !ok {
		rankCache = &RankCache{owners: make(map[uuid.UUID]cachedRecord), cache: skiplist.New()}
		l.cache[key] = rankCache
	}
	l.Unlock()

	rankCache.Lock()
	defer rankCache.Unlock()
	for _, r := range records {
		old, found := rankCache.owners[r.OwnerID]
		switch {
		case !found:
			rankData := newRank(sortOrder, r.Score, r.Subscore, r.OwnerID)
			rankCache.owners[r.OwnerID] = cachedRecord{generation: r.NumScore, record: rankData}
			rankCache.cache.Insert(rankData)
			inserted++
		case r.NumScore > old.generation:
			rankCache.cache.Delete(old.record)
			rankData := newRank(sortOrder, r.Score, r.Subscore, r.OwnerID)
			rankCache.owners[r.OwnerID] = cachedRecord{generation: r.NumScore, record: rankData}
			rankCache.cache.Insert(rankData)
			updated++
		case r.NumScore < old.generation:
			cacheAhead++
		}
	}
	return inserted, updated, cacheAhead
}

type rankReconcilable interface {
	Reconcile(leaderboardId string, sortOrder int, expiryUnix int64, records []RankRecord, enableRanks bool) (inserted, updated, cacheAhead int)
}

// StartLeaderboardRankReconciler 启动对账循环；interval ≤ 0 时什么也不做（默认关闭）。
func StartLeaderboardRankReconciler(ctx context.Context, logger *zap.Logger, db *sql.DB, leaderboardCache LeaderboardCache, rankCache LeaderboardRankCache, config *LeaderboardConfig) {
	if config == nil || config.RankCacheReconcileIntervalSec <= 0 {
		return
	}
	rc, ok := rankCache.(rankReconcilable)
	if !ok {
		logger.Warn("Leaderboard rank cache does not support reconcile, skipping.")
		return
	}
	blacklist := make(map[string]struct{}, len(config.BlacklistRankCache))
	for _, id := range config.BlacklistRankCache {
		blacklist[id] = struct{}{}
	}
	interval := time.Duration(config.RankCacheReconcileIntervalSec) * time.Second
	logger.Info("Leaderboard rank cache reconcile enabled.", zap.Duration("interval", interval))

	go func() {
		// 抖动：避免多个节点同时打 DB
		select {
		case <-ctx.Done():
			return
		case <-time.After(time.Duration(rand.Int63n(int64(interval)))):
		}
		ticker := time.NewTicker(interval)
		defer ticker.Stop()
		for {
			reconcileRankCacheOnce(ctx, logger, db, leaderboardCache, rc, blacklist)
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
			}
		}
	}()
}

func reconcileRankCacheOnce(ctx context.Context, logger *zap.Logger, db *sql.DB, leaderboardCache LeaderboardCache, rc rankReconcilable, blacklist map[string]struct{}) {
	defer func() {
		if r := recover(); r != nil {
			logger.Error("Recovered from panic in leaderboard rank cache reconcile.", zap.Any("error", r))
		}
	}()
	start := time.Now()
	now := start.UTC()
	var boards, inserted, updated, ahead, rows int
	var cursor *LeaderboardAllCursor
	for {
		var list []*Leaderboard
		list, _, cursor = leaderboardCache.ListAll(1_000, false, cursor)
		for _, lb := range list {
			if !lb.EnableRanks {
				continue
			}
			if _, skip := blacklist[lb.Id]; skip {
				continue
			}
			expiry := currentLeaderboardExpiry(lb, now)
			if expiry != 0 && expiry <= now.Unix() {
				continue // 已过期的周期不复活
			}
			records, err := readRankRecords(ctx, db, lb.Id, expiry)
			if err != nil {
				logger.Warn("Leaderboard rank reconcile read failed.", zap.String("leaderboard_id", lb.Id), zap.Error(err))
				if ctx.Err() != nil {
					return
				}
				continue
			}
			i, u, a := rc.Reconcile(lb.Id, lb.SortOrder, expiry, records, lb.EnableRanks)
			boards++
			rows += len(records)
			inserted += i
			updated += u
			ahead += a
		}
		if cursor == nil {
			break
		}
	}
	logger.Info("Leaderboard rank cache reconciled.",
		zap.Int("leaderboards", boards), zap.Int("rows", rows),
		zap.Int("inserted", inserted), zap.Int("updated", updated), zap.Int("cache_ahead", ahead),
		zap.Int64("duration_ms", time.Since(start).Milliseconds()))
}

// readRankRecords 与 leaderboardCacheInitWorker 相同的 keyset 分页查询。
func readRankRecords(ctx context.Context, db *sql.DB, leaderboardId string, expiryUnix int64) ([]RankRecord, error) {
	const batch = 10_000
	expiryTime := time.Unix(expiryUnix, 0).UTC()
	out := make([]RankRecord, 0, 128)
	var score, subscore int64
	var ownerIDStr string
	for {
		query := "SELECT owner_id, score, subscore, num_score FROM leaderboard_record WHERE leaderboard_id = $1 AND expiry_time = $2"
		params := []interface{}{leaderboardId, expiryTime}
		if ownerIDStr != "" {
			query += " AND (leaderboard_id, expiry_time, score, subscore, owner_id) > ($1, $2, $3, $4, $5)"
			params = append(params, score, subscore, ownerIDStr)
		}
		query += fmt.Sprintf(" ORDER BY leaderboard_id ASC, expiry_time ASC, score ASC, subscore ASC, owner_id ASC LIMIT %d", batch)
		rows, err := db.QueryContext(ctx, query, params...)
		if err != nil {
			return nil, err
		}
		n := 0
		for rows.Next() {
			var gen int32
			if err := rows.Scan(&ownerIDStr, &score, &subscore, &gen); err != nil {
				_ = rows.Close()
				return nil, err
			}
			ownerID, err := uuid.FromString(ownerIDStr)
			if err != nil {
				_ = rows.Close()
				return nil, err
			}
			out = append(out, RankRecord{OwnerID: ownerID, Score: score, Subscore: subscore, NumScore: gen})
			n++
		}
		err = rows.Err()
		_ = rows.Close()
		if err != nil {
			return nil, err
		}
		if n < batch {
			return out, nil
		}
	}
}
