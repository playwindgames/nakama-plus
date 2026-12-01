// Copyright 2026 Playwind. Patch layer L13 (rank cache reconcile) tests.
package server

import (
	"testing"
	"time"

	"github.com/gofrs/uuid/v5"
	"github.com/doublemo/nakama-plus/v3/internal/cronexpr"
)

func newTestRankCache(blacklist ...string) *LocalLeaderboardRankCache {
	c := &LocalLeaderboardRankCache{blacklistIds: map[string]struct{}{}, cache: map[LeaderboardWithExpiry]*RankCache{}}
	for _, id := range blacklist {
		c.blacklistIds[id] = struct{}{}
	}
	return c
}

func TestReconcile(t *testing.T) {
	const lb, exp = "lb", int64(0)
	desc := LeaderboardSortOrderDescending
	a, b, c := uuid.Must(uuid.NewV4()), uuid.Must(uuid.NewV4()), uuid.Must(uuid.NewV4())

	t.Run("缓存缺失 → 插入，名次正确", func(t *testing.T) {
		rc := newTestRankCache()
		rc.Insert(lb, desc, 50, 0, 1, exp, a, true) // 缓存里只有 a
		i, u, ah := rc.Reconcile(lb, desc, exp, []RankRecord{
			{OwnerID: a, Score: 50, NumScore: 1},
			{OwnerID: b, Score: 90, NumScore: 1},
			{OwnerID: c, Score: 70, NumScore: 1},
		}, true)
		if i != 2 || u != 0 || ah != 0 {
			t.Fatalf("inserted=%d updated=%d ahead=%d", i, u, ah)
		}
		if rc.Get(lb, exp, b) != 1 || rc.Get(lb, exp, c) != 2 || rc.Get(lb, exp, a) != 3 {
			t.Fatalf("ranks b=%d c=%d a=%d", rc.Get(lb, exp, b), rc.Get(lb, exp, c), rc.Get(lb, exp, a))
		}
	})

	t.Run("DB generation 更新 → 替换为 DB 分数", func(t *testing.T) {
		rc := newTestRankCache()
		rc.Insert(lb, desc, 10, 0, 3, exp, a, true)
		rc.Insert(lb, desc, 20, 0, 1, exp, b, true)
		_, u, _ := rc.Reconcile(lb, desc, exp, []RankRecord{{OwnerID: a, Score: 30, NumScore: 5}, {OwnerID: b, Score: 20, NumScore: 1}}, true)
		if u != 1 || rc.Get(lb, exp, a) != 1 {
			t.Fatalf("updated=%d rank(a)=%d", u, rc.Get(lb, exp, a))
		}
	})

	t.Run("缓存比 DB 新 → 不回退（DB 读取之后才到的写入）", func(t *testing.T) {
		rc := newTestRankCache()
		rc.Insert(lb, desc, 100, 0, 5, exp, a, true)
		rc.Insert(lb, desc, 95, 0, 1, exp, b, true)
		i, u, ah := rc.Reconcile(lb, desc, exp, []RankRecord{{OwnerID: a, Score: 90, NumScore: 4}, {OwnerID: b, Score: 95, NumScore: 1}}, true)
		if i != 0 || u != 0 || ah != 1 {
			t.Fatalf("inserted=%d updated=%d ahead=%d", i, u, ah)
		}
		if rc.Get(lb, exp, a) != 1 {
			t.Fatalf("a 被回退成旧分数：rank=%d", rc.Get(lb, exp, a))
		}
	})

	t.Run("完全一致 → 什么也不做", func(t *testing.T) {
		rc := newTestRankCache()
		rc.Insert(lb, desc, 10, 0, 2, exp, a, true)
		if i, u, ah := rc.Reconcile(lb, desc, exp, []RankRecord{{OwnerID: a, Score: 10, NumScore: 2}}, true); i+u+ah != 0 {
			t.Fatalf("%d %d %d", i, u, ah)
		}
	})

	t.Run("黑名单 / 未开启排名 → 不碰缓存", func(t *testing.T) {
		rc := newTestRankCache(lb)
		if i, _, _ := rc.Reconcile(lb, desc, exp, []RankRecord{{OwnerID: a, Score: 1, NumScore: 1}}, true); i != 0 {
			t.Fatalf("blacklisted inserted %d", i)
		}
		rc2 := newTestRankCache()
		if i, _, _ := rc2.Reconcile(lb, desc, exp, []RankRecord{{OwnerID: a, Score: 1, NumScore: 1}}, false); i != 0 {
			t.Fatalf("ranks disabled inserted %d", i)
		}
	})

	t.Run("多次对账不产生重复节点", func(t *testing.T) {
		rc := newTestRankCache()
		recs := []RankRecord{{OwnerID: a, Score: 1, NumScore: 1}, {OwnerID: b, Score: 2, NumScore: 1}}
		rc.Reconcile(lb, desc, exp, recs, true)
		rc.Reconcile(lb, desc, exp, recs, true)
		key := LeaderboardWithExpiry{LeaderboardId: lb, Expiry: exp}
		if n := rc.cache[key].cache.Len(); n != 2 {
			t.Fatalf("skiplist len = %d, want 2", n)
		}
	})
}

func TestCurrentLeaderboardExpiry(t *testing.T) {
	now := time.Date(2026, 12, 1, 10, 0, 0, 0, time.UTC)
	daily, err := cronexpr.Parse("0 0 * * *")
	if err != nil {
		t.Fatal(err)
	}
	next := time.Date(2026, 12, 2, 0, 0, 0, 0, time.UTC).Unix()
	cases := []struct {
		name string
		lb   *Leaderboard
		want int64
	}{
		{"无重置无结束 → 0", &Leaderboard{}, 0},
		{"只有结束时间", &Leaderboard{EndTime: 12345}, 12345},
		{"每日重置", &Leaderboard{ResetSchedule: daily}, next},
		{"结束时间早于下次重置 → 取结束时间", &Leaderboard{ResetSchedule: daily, EndTime: next - 60}, next - 60},
	}
	for _, c := range cases {
		if got := currentLeaderboardExpiry(c.lb, now); got != c.want {
			t.Fatalf("%s: got %d want %d", c.name, got, c.want)
		}
	}
}
