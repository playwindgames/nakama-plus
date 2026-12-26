// Copyright 2026 Playwind. Patch layer L17 (leaderboard cache sync).

package server

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/doublemo/nakama-kit/pb"
	"github.com/stretchr/testify/require"
	"go.uber.org/zap"
	"go.uber.org/zap/zaptest/observer"
)

// ── 不需要数据库 ─────────────────────────────────────────────────────────────

// 晚到的建榜消息仍然跳过（照收会让已删的榜复活），但要唤醒补榜；其他类型不唤醒。
func TestLeaderboardCacheSyncWakesOnSkippedCreate(t *testing.T) {
	cases := []struct {
		name string
		log  *pb.BinaryLog
		wake bool
	}{
		{"建普通榜", &pb.BinaryLog{Payload: &pb.BinaryLog_LeaderboardCreate{LeaderboardCreate: &pb.Leaderboard_Create{Id: "late"}}}, true},
		{"建锦标赛", &pb.BinaryLog{Payload: &pb.BinaryLog_LeaderboardCreateTournament{LeaderboardCreateTournament: &pb.Leaderboard_CreateTournament{Id: "late", Duration: 60}}}, true},
		{"删榜", &pb.BinaryLog{Payload: &pb.BinaryLog_LeaderboardRemove{LeaderboardRemove: "late"}}, false},
		{"名次写入", &pb.BinaryLog{Payload: &pb.BinaryLog_LeaderboardRankCreate{LeaderboardRankCreate: &pb.Leaderboard_Rank_Insert{LeaderboardId: "late"}}}, false},
		{"组队", &pb.BinaryLog{Payload: &pb.BinaryLog_PartyClose{PartyClose: "p"}}, false},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			cache := newTestLeaderboardCache(zap.NewNop())
			s := &LocalPeer{
				logger: zap.NewNop(), endpoint: &fakeEndpoint{name: "n0"}, binaryLog: NewLocalBinaryLog(zap.NewNop(), "n0"),
				leaderboardCache: cache, leaderboardSyncCh: make(chan struct{}, 1),
			}
			s.binaryLog.SetVersionByNode("n1", 100)
			c.log.Node, c.log.Version = "n1", 90
			s.handleBinaryLog(c.log)
			s.handleBinaryLog(c.log) // 连续跳过两条也不能阻塞，只排一次

			want := 0
			if c.wake {
				want = 1
			}
			require.Len(t, s.leaderboardSyncCh, want)
			require.Nil(t, cache.Get("late"), "晚到的消息本身不能生效")
			require.EqualValues(t, 100, s.binaryLog.GetVersionByNode("n1"), "版本号不能后退")
		})
	}
}

type stubSyncCache struct {
	LeaderboardCache
	added []string
	fresh int
	err   error
}

func (c *stubSyncCache) SyncMissing(ctx context.Context) ([]string, int, error) {
	return c.added, c.fresh, c.err
}

func TestLeaderboardCacheSyncReschedulesOnce(t *testing.T) {
	ids := make([]string, 48)
	for i := range ids {
		ids[i] = fmt.Sprintf("b%d", i)
	}
	cases := []struct {
		name    string
		cache   *stubSyncCache
		updates int64
		warns   int
	}{
		{"补 48 张只重算一次", &stubSyncCache{added: ids, fresh: 48}, 1, 1},
		{"缓存里已有、但第一次在库里看到，也要重算", &stubSyncCache{fresh: 1}, 1, 0},
		{"整份重读换掉的榜被补回（之前见过）", &stubSyncCache{added: ids[:1]}, 1, 1},
		{"没有新榜不重算", &stubSyncCache{}, 0, 0},
		{"查库失败不重算，只告警", &stubSyncCache{err: errors.New("db down")}, 0, 1},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			core, logs := observer.New(zap.WarnLevel)
			sched := &countingScheduler{}
			s := &LocalPeer{ctx: context.Background(), logger: zap.New(core), leaderboardCache: c.cache, leaderboardScheduler: sched}
			s.syncLeaderboards()
			require.Equal(t, c.updates, sched.updated.Load())
			require.Equal(t, c.warns, logs.Len())
		})
	}
}

type panicSyncCache struct {
	LeaderboardCache
	calls chan struct{}
}

func (c *panicSyncCache) SyncMissing(ctx context.Context) ([]string, int, error) {
	c.calls <- struct{}{}
	panic("boom")
}

// 补榜 panic 不能带停集群对账循环：循环要还能响应下一次唤醒。
func TestLeaderboardCacheSyncPanicKeepsReconcileLoop(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	cache := &panicSyncCache{calls: make(chan struct{}, 1)}
	s := &LocalPeer{ctx: ctx, logger: zap.NewNop(), leaderboardCache: cache, leaderboardSyncCh: make(chan struct{}, 1)}
	go s.processClusterReconcile()
	for i := 1; i <= 2; i++ {
		s.wakeLeaderboardSync()
		select {
		case <-cache.calls:
		case <-time.After(2 * time.Second): // 短于对账周期 5 秒，不会走到需要 etcd 的定时分支
			t.Fatalf("第 %d 次唤醒没有执行补榜：对账循环已经停了", i)
		}
	}
}

// ── 需要真实数据库（TEST_DB_URL；没设就跳过，见 schedTestDB） ─────────────────

const syncTestPrefix = "l17-"

func syncTestDB(t *testing.T) *sql.DB {
	t.Helper()
	db := schedTestDB(t)
	clean := func() {
		_, err := db.Exec("DELETE FROM leaderboard WHERE id LIKE $1", syncTestPrefix+"%")
		require.NoError(t, err)
	}
	clean()
	t.Cleanup(func() { clean(); _ = db.Close() })
	return db
}

func newSyncTestNode(t *testing.T, db *sql.DB) *LocalLeaderboardCache {
	t.Helper()
	return NewLocalLeaderboardCache(context.Background(), zap.NewNop(), zap.NewNop(), db).(*LocalLeaderboardCache)
}

func createSyncTestTournament(t *testing.T, node *LocalLeaderboardCache, id string) {
	t.Helper()
	_, created, err := node.CreateTournament(context.Background(), syncTestPrefix+id, true, LeaderboardSortOrderDescending, LeaderboardOperatorBest,
		"", `{"k":1}`, "title", "desc", 3, 0, int(time.Now().Add(time.Hour).Unix()), 60, 100, 5, true, true)
	require.NoError(t, err)
	require.True(t, created)
}

// 启动空档 / 消息全丢：n1 先读完库，n0 才建 48 张，n1 一条消息都没收到。
func TestLeaderboardCacheSyncAddsMissing(t *testing.T) {
	db := syncTestDB(t)
	n0, n1 := newSyncTestNode(t, db), newSyncTestNode(t, db)
	for i := 0; i < 48; i++ {
		createSyncTestTournament(t, n0, fmt.Sprintf("t%d", i))
	}
	_, _, err := n0.Create(context.Background(), syncTestPrefix+"plain", true, LeaderboardSortOrderAscending, LeaderboardOperatorSet, "0 0 * * *", "{}", true)
	require.NoError(t, err)
	require.Nil(t, n1.Get(syncTestPrefix+"t0"))

	added, fresh, err := n1.SyncMissing(context.Background())
	require.NoError(t, err)
	require.Len(t, added, 49)
	require.GreaterOrEqual(t, fresh, 49)
	// 补进来的内容与重启后读到的一致；锦标赛还与建榜节点内存里的一致
	// （普通榜不比后者：Create 只填一部分字段，人数上限、开始时间等要从库里读才有，原来就这样）
	restarted := newSyncTestNode(t, db)
	for _, id := range []string{"t0", "t47", "plain"} {
		require.Equal(t, restarted.Get(syncTestPrefix+id), n1.Get(syncTestPrefix+id))
	}
	for _, id := range []string{"t0", "t47"} {
		want, got := *n0.Get(syncTestPrefix + id), *n1.Get(syncTestPrefix + id)
		require.JSONEq(t, want.Metadata, got.Metadata)
		want.Metadata, got.Metadata = "", ""
		require.Equal(t, want, got)
	}
	require.Len(t, n1.allList, len(n1.leaderboards))
	require.Len(t, n1.allList, len(n1.tournamentList)+len(n1.leaderboardList))

	added, fresh, err = n1.SyncMissing(context.Background())
	require.NoError(t, err)
	require.Empty(t, added, "不能重复补")
	require.Zero(t, fresh, "已经看到过的不能每轮都触发重算")
}

// 只补缺的：已有的不覆盖，库里没有的不删除。
func TestLeaderboardCacheSyncOnlyAdds(t *testing.T) {
	db := syncTestDB(t)
	n0, n1 := newSyncTestNode(t, db), newSyncTestNode(t, db)
	createSyncTestTournament(t, n0, "both")
	n1.Insert(syncTestPrefix+"both", true, 0, 0, "", `{"local":1}`, 1, false)
	n1.Insert(syncTestPrefix+"only-memory", true, 0, 0, "", "{}", 1, true)
	local := n1.Get(syncTestPrefix + "both")

	added, fresh, err := n1.SyncMissing(context.Background())
	require.NoError(t, err)
	require.Empty(t, added)
	require.GreaterOrEqual(t, fresh, 1, "本节点已有、但第一次在库里看到的，也要报给调用方重算")
	require.Same(t, local, n1.Get(syncTestPrefix+"both"))
	require.NotNil(t, n1.Get(syncTestPrefix+"only-memory"))
}

// 查库失败不推进起点，下一轮能补上。
func TestLeaderboardCacheSyncRetriesAfterFailure(t *testing.T) {
	db := syncTestDB(t)
	n0, n1 := newSyncTestNode(t, db), newSyncTestNode(t, db)
	createSyncTestTournament(t, n0, "a")

	from := n1.syncFrom
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	_, _, err := n1.SyncMissing(ctx)
	require.Error(t, err)
	require.Equal(t, from, n1.syncFrom)

	added, _, err := n1.SyncMissing(context.Background())
	require.NoError(t, err)
	require.Equal(t, []string{syncTestPrefix + "a"}, added)
}

// 建榜时间是事务开始的时刻：先开始、后提交的榜，时间早于起点，靠往回多查的 1 分钟补上。
func TestLeaderboardCacheSyncSeesLateCommit(t *testing.T) {
	db := syncTestDB(t)
	n0 := newSyncTestNode(t, db)
	tx, err := db.Begin()
	require.NoError(t, err)
	defer tx.Rollback()
	_, err = tx.Exec("INSERT INTO leaderboard (id) VALUES ($1)", syncTestPrefix+"slow")
	require.NoError(t, err)
	time.Sleep(20 * time.Millisecond)
	createSyncTestTournament(t, n0, "fast")

	n1 := newSyncTestNode(t, db) // 读库时看得到 fast，看不到还没提交的 slow
	require.NotNil(t, n1.Get(syncTestPrefix+"fast"))
	require.NoError(t, tx.Commit())

	added, _, err := n1.SyncMissing(context.Background())
	require.NoError(t, err)
	require.Equal(t, []string{syncTestPrefix + "slow"}, added)
}

// 集群合回后的整份重读：读完库、还没替换时本节点建了榜，替换后这张榜没了，下一轮要补回来。
func TestLeaderboardCacheSyncRestoresBoardLostInRefresh(t *testing.T) {
	db := syncTestDB(t)
	n1 := newSyncTestNode(t, db)
	_, _, err := n1.SyncMissing(context.Background())
	require.NoError(t, err)

	snapshot := newSyncTestNode(t, db) // RefreshAllLeaderboards 读到的内容
	createSyncTestTournament(t, n1, "during-refresh")
	_, _, err = n1.SyncMissing(context.Background()) // 起点已经越过这张榜，也见过它
	require.NoError(t, err)
	n1.leaderboards, n1.allList = snapshot.leaderboards, snapshot.allList
	n1.tournamentList, n1.leaderboardList, n1.syncFrom = snapshot.tournamentList, snapshot.leaderboardList, snapshot.syncFrom
	require.Nil(t, n1.Get(syncTestPrefix+"during-refresh"))

	added, _, err := n1.SyncMissing(context.Background())
	require.NoError(t, err)
	require.Equal(t, []string{syncTestPrefix + "during-refresh"}, added)
}

// 数据库时钟比游戏服快或慢 2 小时都不能漏：起点只和库里的时间比，不看本机时钟。
func TestLeaderboardCacheSyncIgnoresNodeClock(t *testing.T) {
	for _, skew := range []time.Duration{-2 * time.Hour, 2 * time.Hour} {
		t.Run(skew.String(), func(t *testing.T) {
			db := syncTestDB(t)
			insert := func(id string, at time.Time) {
				_, err := db.Exec("INSERT INTO leaderboard (id, create_time) VALUES ($1, $2)", syncTestPrefix+id, at)
				require.NoError(t, err)
			}
			dbNow := time.Now().Add(skew).Truncate(time.Microsecond)
			n1 := newSyncTestNode(t, db)
			insert("old", dbNow)
			n1.syncFrom = dbNow // 相当于启动时读到的最新一张是 old
			insert("new", dbNow.Add(time.Second))

			added, _, err := n1.SyncMissing(context.Background())
			require.NoError(t, err)
			require.Contains(t, added, syncTestPrefix+"new")
			require.False(t, n1.syncFrom.Before(dbNow.Add(time.Second)))
		})
	}
}
