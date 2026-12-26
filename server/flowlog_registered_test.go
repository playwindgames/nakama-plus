package server

import (
	"context"
	"testing"

	"github.com/gofrs/uuid/v5"
	"github.com/stretchr/testify/require"
)

// 总注册数只数建完号的玩家，和注册行（PlayerRegister）、后端的注册数指标同一口径；只登录没建号的不算。
func TestCountRegisteredPlayers(t *testing.T) {
	db := NewDB(t)
	defer db.Close()
	ctx := context.Background()

	before, err := countRegisteredPlayers(ctx, db)
	require.NoError(t, err)

	newUser := func() uuid.UUID {
		id := uuid.Must(uuid.NewV4())
		_, err := db.ExecContext(ctx, "INSERT INTO users (id, username) VALUES ($1, $2)", id, id.String())
		require.NoError(t, err)
		t.Cleanup(func() {
			_, _ = db.Exec("DELETE FROM storage WHERE user_id = $1", id)
			_, _ = db.Exec("DELETE FROM users WHERE id = $1", id)
		})
		return id
	}
	put := func(id uuid.UUID, collection, key string) {
		_, err := db.ExecContext(ctx, "INSERT INTO storage (collection, key, user_id, value, version) VALUES ($1, $2, $3, '{\"value\":1}', 'v')", collection, key, id)
		require.NoError(t, err)
	}

	newUser() // 只登录、没建号
	unfinished := newUser()
	put(unfinished, "ModelProperty", "GuildCurrent") // 有别的存档，没建完号
	put(unfinished, "Other", "Initialized")
	for i := 0; i < 2; i++ {
		created := newUser()
		put(created, "ModelProperty", "Initialized")
		put(created, "ModelProperty", "GuildCurrent")
	}

	after, err := countRegisteredPlayers(ctx, db)
	require.NoError(t, err)
	require.Equal(t, before+2, after)
}
