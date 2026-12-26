package server

import (
	"context"
	"database/sql"
)

// countRegisteredPlayers 是流水 onlinecnt.registernum（总注册数）的来源：数建完号的玩家，只登录没建号的不算。
// 条件与后端 nkmta-backend src/metrics/register-metrics.ts 的 COUNT_SQL 一致，两处要一起改；
// 注册行（PlayerRegister）也在同一时刻发，三个数才对得上。
// 不用后端已算好的数：它靠本节点玩家的心跳触发刷新，没人在线的节点会一直报旧数，且查询没有超时。
func countRegisteredPlayers(ctx context.Context, db *sql.DB) (int64, error) {
	var n int64
	err := db.QueryRowContext(ctx, "SELECT count(*) FROM storage WHERE collection = 'ModelProperty' AND key = 'Initialized'").Scan(&n)
	return n, err
}
