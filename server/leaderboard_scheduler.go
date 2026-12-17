// Copyright 2018 The Nakama Authors
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package server

import (
	"context"
	"database/sql"
	"errors"
	"time"

	"github.com/doublemo/nakama-common/api"
	"github.com/doublemo/nakama-kit/kit"
	"go.uber.org/atomic"
	"go.uber.org/zap"
	"google.golang.org/protobuf/types/known/timestamppb"
)

type LeaderboardSchedulerCallback struct {
	id          string
	leaderboard *Leaderboard
	ts          int64
	t           time.Time
}

type LeaderboardScheduler interface {
	Start(runtime *Runtime)
	Pause()
	Resume()
	Stop()
	Update()
}

type LocalLeaderboardScheduler struct {
	logger    *zap.Logger
	db        *sql.DB
	config    Config
	cache     LeaderboardCache
	rankCache LeaderboardRankCache

	fnLeaderboardReset RuntimeLeaderboardResetFunction
	fnTournamentReset  RuntimeTournamentResetFunction
	fnTournamentEnd    RuntimeTournamentEndFunction
	fnCanRun           func(string) bool

	started bool
	active  *atomic.Uint32
	queue   chan *LeaderboardSchedulerCallback

	updateCh chan struct{}

	ctx         context.Context
	ctxCancelFn context.CancelFunc
}

func NewLocalLeaderboardScheduler(logger *zap.Logger, db *sql.DB, config Config, cache LeaderboardCache, rankCache LeaderboardRankCache) LeaderboardScheduler {
	ctx, ctxCancelFn := context.WithCancel(context.Background())
	s := &LocalLeaderboardScheduler{
		logger:    logger,
		db:        db,
		config:    config,
		cache:     cache,
		rankCache: rankCache,

		queue:    make(chan *LeaderboardSchedulerCallback, config.GetLeaderboard().CallbackQueueSize),
		active:   atomic.NewUint32(1),
		updateCh: make(chan struct{}, 1),

		ctx:         ctx,
		ctxCancelFn: ctxCancelFn,
	}

	// Ensure trimming of expired scores that don't have resets or functions attached.
	go func() {
		ticker := time.NewTicker(1 * time.Hour)
		defer ticker.Stop()

		for {
			select {
			case <-ctx.Done():
				return
			case t := <-ticker.C:
				s.rankCache.TrimExpired(t.Unix())
			}
		}
	}()

	return s
}

func (ls *LocalLeaderboardScheduler) Start(runtime *Runtime) {
	ls.logger.Info("Leaderboard scheduler start")
	ls.started = true

	ls.fnLeaderboardReset = runtime.LeaderboardReset()
	ls.fnTournamentReset = runtime.TournamentReset()
	ls.fnTournamentEnd = runtime.TournamentEnd()
	ls.installCanRun(runtime)

	for i := 0; i < ls.config.GetLeaderboard().CallbackQueueWorkers; i++ {
		go ls.invokeCallback()
	}

	go ls.scheduleLoop()

	ls.Update()
}

// installCanRun 装配集群归属判定：决定某个榜的回调是否由本节点执行。
// 集群里每个节点都会把到期的榜放进 queue，若不判定归属，周榜结算会被执行 N 次。
//
// 🔴 peer MUST 在闭包内部取，不得在装配时快照 —— main.go 里
// leaderboardScheduler.Start(runtime) 在 NewLocalPeer 之前，装配时取必然拿到
// ok == false，而下面那条兜底会让每个节点都认为回调归自己 ⇒ 多节点重复发奖，
// 且不报错、不打日志。
func (ls *LocalLeaderboardScheduler) installCanRun(runtime *Runtime) {
	ls.fnCanRun = func(key string) bool {
		peer, ok := runtime.GetPeer()
		if !ok {
			// 未接入集群：单节点行为，总是可运行。
			return true
		}

		// playwind L14 R1：本节点的 etcd 注册不健康（租约丢失 / 正在重新注册 / 刚注册还没被别人看到）时，
		// 其他节点可能已经不把本节点算进哈希环、接手了本节点的榜 ⇒ 本节点执行就是重复发奖。宁漏不重。
		if h, ok := peer.(registrationHealthReporter); ok && !h.RegistrationHealthy() {
			ls.logger.Warn("Leaderboard scheduler skipping callback: local etcd registration unhealthy",
				zap.String("leaderboard_id", key))
			return false
		}

		service, ok := peer.GetServiceRegistry().Get(kit.SERVICE_NAME)
		if !ok {
			// fail-closed：宁可漏一次也不能重复发奖。
			// 但必须可观测 —— 注册中心抖动时每个节点都走到这里，
			// 结果是全集群静默丢回调（spec D8）。
			ls.logger.Warn("Leaderboard scheduler cannot resolve service registry, skipping callback",
				zap.String("leaderboard_id", key))
			return false
		}

		node := service.GetNodeByByHashRing(key)
		if node == "" && peer.Leader() {
			return true
		}
		return node == peer.Local().Name()
	}
}

func (ls *LocalLeaderboardScheduler) Pause() {
	ls.logger.Info("Leaderboard scheduler pause")
	if !ls.active.CompareAndSwap(1, 0) {
		return
	}
	// Wake the scheduling loop so it sees the paused state immediately.
	select {
	case ls.updateCh <- struct{}{}:
	default:
	}
}

func (ls *LocalLeaderboardScheduler) Resume() {
	ls.logger.Info("Leaderboard scheduler resume")
	if !ls.active.CompareAndSwap(0, 1) {
		return
	}
	ls.Update()
}

func (ls *LocalLeaderboardScheduler) Stop() {
	ls.ctxCancelFn()
}

// Update signals the scheduling loop to recompute its next wake time.
func (ls *LocalLeaderboardScheduler) Update() {
	if !ls.started {
		return
	}
	select {
	case ls.updateCh <- struct{}{}:
	default:
	}
}

func (ls *LocalLeaderboardScheduler) scheduleLoop() {
	// playwind L16（移植上游 #2570 c1b25da8c）：按「已看到的时刻」推进，而不是按 Update() 时的当前时间重算，
	// 原来 Update() 恰好撞上到期时刻会跳过这一期回调；开始时间在未来的锦标赛第一期也不会触发。
	lastSeenTs := time.Now().UTC().Unix()
	for {
		// While paused, block until a signal arrives.
		if ls.active.Load() == 0 {
			select {
			case <-ls.ctx.Done():
				return
			case <-ls.updateCh:
			}
			// Hooks that came due while paused are skipped.
			lastSeenTs = max(lastSeenTs, time.Now().UTC().Unix())
			continue
		}

		endActiveTs, expiryTs, endActiveIds, expiryIds := ls.computeNext(lastSeenTs)

		// Pick the earlier of the two deadlines as the next wake time.
		wakeTs := int64(-1)
		if endActiveTs > 0 {
			wakeTs = endActiveTs
		}
		if expiryTs > 0 && (wakeTs < 0 || expiryTs < wakeTs) {
			wakeTs = expiryTs
		}

		ls.logger.Info("Leaderboard scheduler update",
			zap.Int64("end_active_ts", endActiveTs),
			zap.Int("end_active_count", len(endActiveIds)),
			zap.Int64("expiry_ts", expiryTs),
			zap.Int("expiry_count", len(expiryIds)),
		)

		// 集群验收所依赖的定时器侧信号（spec D9）。3.40 删掉了 3.38 血统里的
		// "Setting timer to run end active/expiry" 两行，而形态 1 / 形态 2 的鉴别
		// 靠的正是 expiry 的 **Duration 符号**（负 = 目标时刻已过去 = 定时器从未武装），
		// 时间戳字段不会是负数、判别不了。ID 集合完整性靠 ids 数组，也一并加回。
		ls.logger.Debug("Setting timer to run leaderboard hooks",
			zap.Int64("end_active_ts", endActiveTs),
			zap.Strings("end_active_ids", endActiveIds),
			zap.Int64("expiry_ts", expiryTs),
			zap.Strings("expiry_ids", expiryIds),
			zap.Duration("expiry_in", time.Until(time.Unix(expiryTs, 0).UTC())),
		)

		if wakeTs < 0 {
			// Nothing to schedule, block until Update() signals or context is cancelled.
			select {
			case <-ls.ctx.Done():
				return
			case <-ls.updateCh:
				// Nothing was due as of the last computation, so skip deadlines before now that belong to
				// leaderboards created or updated since.
				lastSeenTs = max(lastSeenTs, time.Now().UTC().Unix())
				continue
			}
		}

		wakeTime := time.Unix(wakeTs, 0).UTC()
		delay := max(time.Until(wakeTime), 0)

		timer := time.NewTimer(delay)
		select {
		case <-ls.ctx.Done():
			timer.Stop()
			return

		case <-ls.updateCh:
			// Update() called while waiting for next hook execution, stop timer and recalculate new wake time.
			timer.Stop()
			// Nothing was due before the wake time, so advance the last seen time up to now, but not past the wake time.
			lastSeenTs = max(lastSeenTs, min(time.Now().UTC().Unix(), wakeTs-1))
		case <-timer.C:
			ls.processHooks(wakeTs, endActiveTs, expiryTs, endActiveIds, expiryIds)
			lastSeenTs = wakeTs
		}
	}
}

func (ls *LocalLeaderboardScheduler) processHooks(ts int64, endActiveTs, expiryTs int64, endActiveIds, expiryIds []string) {
	if ls.active.Load() != 1 {
		return
	}

	if endActiveTs > 0 && endActiveTs <= ts {
		ls.processEndActive(time.Unix(endActiveTs, 0).UTC(), endActiveIds)
	}
	if expiryTs > 0 && expiryTs <= ts {
		ls.rankCache.TrimExpired(expiryTs)
		ls.processExpiry(time.Unix(expiryTs, 0).UTC(), expiryIds)
	}
}

func (ls *LocalLeaderboardScheduler) computeNext(now int64) (endActiveTs, expiryTs int64, endActiveIds []string, expiryIds []string) {
	endActiveTs = -1
	expiryTs = -1

	var cursor *LeaderboardAllCursor
	for {
		var leaderboards []*Leaderboard
		leaderboards, _, cursor = ls.cache.ListAll(1_000, false, cursor)

		for _, l := range leaderboards {
			// Never look before the leaderboard existed.
			fromUnix := max(now, l.CreateTime)

			if l.IsTournament() {
				if l.ResetSchedule != nil {
					// Look from the start at the earliest, or the first cycle is missed; only tournaments with a reset schedule depend on this time.
					fromUnix = max(fromUnix, l.StartTime)
				}
				_, endActive, expiry := calculateTournamentDeadlines(l.StartTime, l.EndTime, int64(l.Duration), l.ResetSchedule, time.Unix(fromUnix, 0).UTC())

				if l.EndTime > 0 && l.EndTime < fromUnix {
					// Tournament has ended permanently.
					continue
				}

				if endActive > 0 && fromUnix < endActive {
					if endActiveTs < 0 || endActive < endActiveTs {
						endActiveTs = endActive
						endActiveIds = []string{l.Id}
					} else if endActive == endActiveTs {
						endActiveIds = append(endActiveIds, l.Id)
					}
				}

				if expiry > 0 && fromUnix < expiry {
					if expiryTs < 0 || expiry < expiryTs {
						expiryTs = expiry
						expiryIds = []string{l.Id}
					} else if expiry == expiryTs {
						expiryIds = append(expiryIds, l.Id)
					}
				}
			} else {
				// Leaderboards don't end, only check for expiry.
				if l.ResetSchedule != nil {
					expiry := l.ResetSchedule.Next(time.Unix(fromUnix, 0).UTC()).UTC().Unix()
					if expiryTs < 0 || expiry < expiryTs {
						expiryTs = expiry
						expiryIds = []string{l.Id}
					} else if expiry == expiryTs {
						expiryIds = append(expiryIds, l.Id)
					}
				}
			}
		}

		if cursor == nil {
			break
		}
	}
	return
}

func (ls *LocalLeaderboardScheduler) processEndActive(t time.Time, ids []string) {
	if ls.fnTournamentEnd == nil {
		return
	}

	ts := t.Unix()
	tMinusOne := time.Unix(ts-1, 0).UTC()

	ls.logger.Info("Leaderboard scheduler end active", zap.Int("count", len(ids)))

	go func() {
		for _, id := range ids {
			select {
			case ls.queue <- &LeaderboardSchedulerCallback{id: id, ts: ts, t: tMinusOne}:
			case <-ls.ctx.Done():
				return
			}
		}
	}()
}

func (ls *LocalLeaderboardScheduler) processExpiry(t time.Time, ids []string) {
	ts := t.Unix()
	tMinusOne := time.Unix(ts-1, 0).UTC()

	ls.logger.Info("Leaderboard scheduler expiry reset", zap.Int("count", len(ids)))

	go func() {
		// Queue the current set of leaderboard and tournament resets.
		// Executes inside a goroutine to ensure further invocation timings are not skewed.
		for _, id := range ids {
			leaderboard := ls.cache.Get(id)
			if leaderboard == nil {
				// Cached entry was deleted before it reached the scheduler here.
				continue
			}
			if !leaderboard.IsTournament() && ls.fnLeaderboardReset == nil {
				// Skip further processing if there is no leaderboard reset callback registered.
				// Tournaments have some processing to do even if no callback is registered.
				continue
			}
			select {
			case ls.queue <- &LeaderboardSchedulerCallback{id: id, leaderboard: leaderboard, ts: ts, t: tMinusOne}:
			case <-ls.ctx.Done():
				return
			}
		}
	}()
}

func (ls *LocalLeaderboardScheduler) invokeCallback() {
	for {
		select {
		case <-ls.ctx.Done():
			return
		case callback := <-ls.queue:
			if callback.leaderboard != nil {
				// 集群归属判定：不判定的话，集群里每个节点都会把到期的榜放进 queue，
				// 周榜结算会被执行 N 次。
				if ok := ls.fnCanRun(callback.leaderboard.Id); !ok {
					continue
				}
				// 执行侧信号（spec D9）。定时器侧信号证明不了「谁执行了」——
				// 集群里每个节点看同一个库、算出的 ID 集合是一样的。
				// 而 invokeCallback 的成功路径此前不打任何日志（只有失败才有 Warn）。
				// Task 12 的「不重不漏」判据建立在这条上，两处用同一个 message
				// 便于按节点聚合做集合运算。
				ls.logger.Debug("Leaderboard callback accepted by this node",
					zap.String("leaderboard_id", callback.leaderboard.Id))

				if callback.leaderboard.IsTournament() {
					// Tournament, fetch most up-to-date info for size etc.
					// Some processing is needed even if there is no runtime callback registered for tournament reset.
					query := `SELECT
id, sort_order, operator, reset_schedule, metadata, create_time,
category, description, duration, end_time, max_size, max_num_score, title, size, start_time
FROM leaderboard
WHERE id = $1`
					row := ls.db.QueryRowContext(ls.ctx, query, callback.id)
					tournament, err := parseTournament(row, callback.t)
					if err != nil {
						ls.logger.Error("Error retrieving tournament to invoke reset callback", zap.Error(err), zap.String("id", callback.id))
						continue
					}

					// Reset tournament size in DB to make it immediately usable for the next active period.
					if _, err := ls.db.ExecContext(ls.ctx, "UPDATE leaderboard SET size = 0 WHERE id = $1", callback.id); err != nil {
						ls.logger.Error("Could not reset leaderboard size", zap.Error(err), zap.String("id", callback.id))
					}

					if ls.fnTournamentReset != nil {
						if err := ls.fnTournamentReset(ls.ctx, tournament, int64(tournament.EndActive), int64(tournament.NextReset)); err != nil {
							ls.logger.Warn("Failed to invoke tournament reset callback", zap.Error(err))
						}
					}
				} else {
					// Leaderboard.
					// fnLeaderboardReset cannot be nil here, if it was the callback would not be queued at all.
					l := &api.Leaderboard{
						Id:            callback.leaderboard.Id,
						SortOrder:     uint32(callback.leaderboard.SortOrder),
						Operator:      OperatorIntToEnum[callback.leaderboard.Operator],
						PrevReset:     uint32(calculatePrevReset(callback.t, callback.leaderboard.StartTime, callback.leaderboard.ResetSchedule)),
						NextReset:     uint32(callback.leaderboard.ResetSchedule.Next(callback.t).UTC().Unix()),
						Metadata:      callback.leaderboard.Metadata,
						CreateTime:    &timestamppb.Timestamp{Seconds: callback.leaderboard.CreateTime},
						Authoritative: callback.leaderboard.Authoritative,
					}
					if err := ls.fnLeaderboardReset(ls.ctx, l, callback.ts); err != nil {
						ls.logger.Warn("Failed to invoke leaderboard reset callback", zap.Error(err))
					}
				}
			} else {
				// 同上：tournament end 路径也必须判定归属。
				if ok := ls.fnCanRun(callback.id); !ok {
					continue
				}
				ls.logger.Debug("Leaderboard callback accepted by this node",
					zap.String("leaderboard_id", callback.id))

				query := `SELECT
id, sort_order, operator, reset_schedule, metadata, create_time,
category, description, duration, end_time, max_size, max_num_score, title, size, start_time
FROM leaderboard
WHERE id = $1`
				row := ls.db.QueryRowContext(ls.ctx, query, callback.id)
				tournament, err := parseTournament(row, callback.t)
				if err != nil {
					if !errors.Is(err, sql.ErrNoRows) {
						// Do not log if tournament was deleted before it reached the scheduler here.
						ls.logger.Error("Error retrieving tournament to invoke end callback", zap.Error(err), zap.String("id", callback.id))
					}
					continue
				}

				// fnTournamentEnd cannot be nil here, if it was the callback would not be queued at all.
				if err := ls.fnTournamentEnd(ls.ctx, tournament, int64(tournament.EndActive), int64(tournament.NextReset)); err != nil {
					ls.logger.Warn("Failed to invoke tournament end callback", zap.Error(err))
				}
			}
		}
	}
}
