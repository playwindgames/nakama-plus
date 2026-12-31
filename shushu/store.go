package shushu

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"strconv"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/stdlib"
)

// Everything is kept in the server's storage table and owned by the system user, so it is not deleted with an account.
// The collection names are shared with src/shushu/online-session.ts in nkmta-backend.
const (
	systemUserID = "00000000-0000-0000-0000-000000000000"

	// One row per player who is online, keyed by user ID. Written by the runtime code.
	sessionCollection = "OnlineSession"
	// Events waiting to be sent. Must sort after sessionCollection: the server writes a batch in collection order, and
	// this module changes the session row first. In any other order the two can deadlock and hold up a login.
	outboxCollection = "OnlineSessionOutbox"
	// Events the receiver refuses, kept for inspection.
	rejectedCollection = "OnlineSessionRejected"
	// A single row naming the node that sweeps and sends.
	leaseCollection = "OnlineSessionLease"
	leaseKey        = "leader"

	leaseDuration = 30 * time.Second

	lockTimeout      = time.Second
	statementTimeout = 3 * time.Second
)

const dbNowMs = "(extract(epoch FROM clock_timestamp()) * 1000)::bigint"

type store struct {
	db    *sql.DB
	owner string
}

// openDB returns a small pool of its own. A login waits for whoever holds the row of its session, so no statement of
// this module may wait or run for long, and it must not use up the connections of the game.
func openDB(cc pgx.ConnConfig) *sql.DB {
	c := cc.Copy()
	c.RuntimeParams["lock_timeout"] = strconv.FormatInt(lockTimeout.Milliseconds(), 10)
	c.RuntimeParams["statement_timeout"] = strconv.FormatInt(statementTimeout.Milliseconds(), 10)
	c.RuntimeParams["application_name"] = "nakama-shushu"
	// The driver prepares every statement. After five executions PostgreSQL may switch to a plan that ignores the
	// arguments, and guess wrong by orders of magnitude which collection is large.
	c.RuntimeParams["plan_cache_mode"] = "force_custom_plan"
	// Statements that want rows in the order of their keys get them from the primary key. PostgreSQL would rather read
	// a whole collection and sort it when it believes there is next to nothing in it.
	c.RuntimeParams["enable_sort"] = "off"
	// Before PostgreSQL 18 a sort that cannot be avoided then looks so expensive that the statement gets compiled first,
	// which takes far longer than running it.
	c.RuntimeParams["jit"] = "off"
	db := stdlib.OpenDB(*c)
	db.SetMaxOpenConns(3)
	db.SetMaxIdleConns(2)
	db.SetConnMaxLifetime(5 * time.Minute)
	return db
}

func withTimeout(ctx context.Context) (context.Context, context.CancelFunc) {
	return context.WithTimeout(ctx, statementTimeout+time.Second)
}

func (s *store) exec(ctx context.Context, query string, args ...any) (int64, error) {
	ctx, cancelFn := withTimeout(ctx)
	defer cancelFn()
	res, err := s.db.ExecContext(ctx, query, args...)
	if err != nil {
		return 0, err
	}
	return res.RowsAffected()
}

// acquireLease takes or extends the lease. Time is the database's, so nodes with different clocks agree on it.
// gapFrom is when reporting last stopped for longer than reportingGap, 0 if it never did.
func (s *store) acquireLease(ctx context.Context) (held bool, gapFrom int64, err error) {
	ctx, cancelFn := withTimeout(ctx)
	defer cancelFn()
	err = s.db.QueryRowContext(ctx, `
INSERT INTO storage AS l (collection, key, user_id, value, version, read, write)
VALUES ($1, $2, $3, jsonb_build_object('owner', $4::text, 'until', `+dbNowMs+` + $5::bigint, 'aliveAt', `+dbNowMs+`, 'gapFrom', 0, 'gapTo', 0, 'lastMinute', 0), md5($4::text), 0, 0)
ON CONFLICT (collection, key, user_id) DO UPDATE SET
	value = l.value || jsonb_build_object('owner', $4::text, 'until', `+dbNowMs+` + $5::bigint, 'aliveAt', `+dbNowMs+`,
		'gapFrom', CASE WHEN `+dbNowMs+` - (l.value->>'aliveAt')::bigint > $6::bigint THEN l.value->'aliveAt' ELSE l.value->'gapFrom' END,
		'gapTo', CASE WHEN `+dbNowMs+` - (l.value->>'aliveAt')::bigint > $6::bigint THEN to_jsonb(`+dbNowMs+`) ELSE l.value->'gapTo' END),
	update_time = now()
WHERE l.value->>'owner' = $4::text OR (l.value->>'until')::bigint < `+dbNowMs+`
RETURNING (value->>'gapFrom')::bigint`,
		leaseCollection, leaseKey, systemUserID, s.owner, leaseDuration.Milliseconds(), reportingGap.Milliseconds()).Scan(&gapFrom)
	if errors.Is(err, sql.ErrNoRows) {
		return false, 0, nil
	}
	return err == nil, gapFrom, err
}

func (s *store) releaseLease(ctx context.Context) error {
	_, err := s.exec(ctx, `UPDATE storage SET value = value || '{"until": 0}', update_time = now()
WHERE collection = $1 AND key = $2 AND user_id = $3 AND value->>'owner' = $4`, leaseCollection, leaseKey, systemUserID, s.owner)
	return err
}

// sessions reads all open sessions. Fields are read as text: one unreadable object must not fail the whole query.
// LATERAL with LIMIT makes the database look up each player by itself. With plain joins and no statistics yet (after a
// restore, a major upgrade, on a new database) it reads all players once for every session and never finishes in time.
func (s *store) sessions(ctx context.Context) ([]session, error) {
	ctx, cancelFn := withTimeout(ctx)
	defer cancelFn()
	rows, err := s.db.QueryContext(ctx, `
SELECT o.key, o.version, o.value->>'openedAt', c.user_id IS NULL, l.value->>'released', l.value->>'releasedAt',
	l.value->>'heartbeatAt', l.value->>'acquiredAt', c.value->>'activeAt'
FROM storage o
LEFT JOIN LATERAL (SELECT value FROM storage
	WHERE collection = 'ServerMeta' AND key = 'LoginSession' AND user_id = o.key::uuid LIMIT 1) l ON true
LEFT JOIN LATERAL (SELECT user_id, value FROM storage
	WHERE collection = 'ServerMeta' AND key = 'CommitMeta' AND user_id = o.key::uuid LIMIT 1) c ON true
WHERE o.collection = $1 AND o.user_id = $2`, sessionCollection, systemUserID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []session
	for rows.Next() {
		var one session
		var openedAt, released, releasedAt, heartbeatAt, acquiredAt, activeAt sql.NullString
		if err := rows.Scan(&one.userID, &one.version, &openedAt, &one.gone, &released, &releasedAt, &heartbeatAt, &acquiredAt, &activeAt); err != nil {
			return nil, err
		}
		one.openedAt, one.releasedAt, one.released = millis(openedAt), millis(releasedAt), released.String == "true"
		one.heartbeatAt, one.acquiredAt, one.activeAt = millis(heartbeatAt), millis(acquiredAt), millis(activeAt)
		out = append(out, one)
	}
	return out, rows.Err()
}

func millis(v sql.NullString) int64 {
	f, err := strconv.ParseFloat(v.String, 64)
	if err != nil {
		return 0
	}
	return int64(f)
}

// savedRole selects what a logout reports about the role of the user in d.key. Collections, keys and numbers are those
// of the game's save (PropertyNames and CurrencyAmountRec in nkmta-backend); the runtime code reads the same ones in
// src/shushu/online-session.ts.
const savedRole = `(SELECT jsonb_strip_nulls(jsonb_build_object(
		'level', i.value->'41', 'maxStage', i.value->'35', 'loginDay', i.value->'42', 'power', l.value->'1002', 'name', t.value->'2005',
		'gold', c.value->'0'->'i'->1, 'diamond', c.value->'1'->'i'->1, 'stamina', c.value->'2'->'i'->1))
	FROM (SELECT d.key::uuid AS id) u
	LEFT JOIN storage i ON i.collection = 'Property' AND i.key = 'Int' AND i.user_id = u.id
	LEFT JOIN storage l ON l.collection = 'Property' AND l.key = 'Long' AND l.user_id = u.id
	LEFT JOIN storage t ON t.collection = 'Property' AND t.key = 'String' AND t.user_id = u.id
	LEFT JOIN storage c ON c.collection = 'Record' AND c.key = 'CurrencyAmountRec' AND c.user_id = u.id)`

// userKeyPrefix starts the outbox key of a player's user properties. There is one row per player, which a later logout
// replaces, so older values can never arrive after newer ones. The runtime code uses the same key.
const userKeyPrefix = "user-"

// countKeyPrefix starts the outbox key of an online count. All other keys are session IDs of logouts.
const countKeyPrefix = "ccu-"

// closeSession removes a session and stores its logout in one statement, so a login never waits for this process in
// between. It reports false if the row changed since it was read: the player came back.
func (s *store) closeSession(ctx context.Context, one session, closedAt int64) (bool, error) {
	n, err := s.exec(ctx, `
WITH d AS (
	DELETE FROM storage WHERE collection = $1 AND key = $2 AND user_id = $3 AND version = $4 RETURNING key, value
), e AS (
	SELECT d.value->>'sid' AS sid, d.value || jsonb_build_object('kind', 'logout', 'uid', d.key, 'closedAt', $5::bigint, 'save', `+savedRole+`) AS value FROM d
), u AS (
	INSERT INTO storage (collection, key, user_id, value, version, read, write)
	SELECT $6, $7::text || (e.value->>'uid'), $3, x.value, md5(x.value::text), 0, 0
	FROM e, LATERAL (SELECT e.value || '{"kind": "user"}' AS value) x WHERE e.value->'save'->'level' IS NOT NULL
	ON CONFLICT (collection, key, user_id) DO UPDATE SET value = excluded.value, version = excluded.version, update_time = now()
)
INSERT INTO storage (collection, key, user_id, value, version, read, write)
SELECT $6, e.sid, $3, e.value, md5(e.value::text), 0, 0 FROM e ON CONFLICT DO NOTHING`,
		sessionCollection, one.userID, systemUserID, one.version, closedAt, outboxCollection, userKeyPrefix)
	return n > 0, err
}

// addOnlineCount stores the online count of a minute, at most once however many nodes try.
func (s *store) addOnlineCount(ctx context.Context, region string, minute int64, count int) (bool, error) {
	value, err := json.Marshal(event{Kind: kindCCU, Region: region, Minute: minute, Count: count})
	if err != nil {
		return false, err
	}
	n, err := s.exec(ctx, `
WITH l AS (
	UPDATE storage SET value = value || jsonb_build_object('lastMinute', $5::bigint), update_time = now()
	WHERE collection = $1 AND key = $2 AND user_id = $3 AND value->>'owner' = $4 AND (value->>'lastMinute')::bigint < $5::bigint
	RETURNING 1
)
INSERT INTO storage (collection, key, user_id, value, version, read, write)
SELECT $6, $7, $3, $8::jsonb, md5($8::text), 0, 0 FROM l ON CONFLICT DO NOTHING`,
		leaseCollection, leaseKey, systemUserID, s.owner, minute, outboxCollection, countKeyPrefix+strconv.FormatInt(minute, 10), string(value))
	return n > 0, err
}

// ownedBySystem goes with every statement that looks for keys in a collection that can be large. Only the system user's
// rows count: players can write to any collection under their own ID. "IS TRUE" keeps PostgreSQL from using an index that
// has user_id before key. It would go through all rows of the system user, and it prefers that when it does not know yet
// how many there are. Unlike a cast, it does not spoil the estimate.
const ownedBySystem = "(user_id = '" + systemUserID + "') IS TRUE"

type pending struct {
	key     string
	version string
	value   []byte
}

// pending returns waiting events, taking turns between online counts, user properties and logouts. If the receiver
// refuses one kind, the others still get through, and show that the refused events are to blame rather than the
// configuration. Each kind is a range of the primary key, so this stays fast with a large backlog. The order within a
// kind does not matter: every event carries its own time.
func (s *store) pending(ctx context.Context, limit int) ([]pending, error) {
	ctx, cancelFn := withTimeout(ctx)
	defer cancelFn()
	rows, err := s.db.QueryContext(ctx, `
SELECT key, version, value FROM (
	(SELECT key, version, value, 1 AS kind, row_number() OVER (ORDER BY key) AS turn FROM storage
		WHERE collection = $1 AND `+ownedBySystem+` AND key >= $3 AND key < $3 || 'z' ORDER BY key LIMIT $2)
	UNION ALL
	(SELECT key, version, value, 2, row_number() OVER (ORDER BY key) FROM storage
		WHERE collection = $1 AND `+ownedBySystem+` AND key >= $4 AND key < $4 || 'z' ORDER BY key LIMIT $2)
	UNION ALL
	(SELECT key, version, value, 3, row_number() OVER (ORDER BY key) FROM storage
		WHERE collection = $1 AND `+ownedBySystem+` AND key < $4 AND key NOT LIKE $3 || '%' ORDER BY key LIMIT $2)
) x ORDER BY turn, kind LIMIT $2`, outboxCollection, limit, countKeyPrefix, userKeyPrefix)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []pending
	for rows.Next() {
		var p pending
		if err := rows.Scan(&p.key, &p.version, &p.value); err != nil {
			return nil, err
		}
		out = append(out, p)
	}
	return out, rows.Err()
}

// outboxRow selects where the row with the given key is. Asking for the first row in the order of the keys, rather than
// for a key equal to the given one, leaves the primary key as the only index to use. When statistics are out of date all
// indexes look equally good to PostgreSQL, and those with user_id or read before key are walked from end to end.
func outboxRow(key string) string {
	return `(SELECT ctid FROM storage WHERE collection = $1 AND ` + ownedBySystem + ` AND key >= ` + key + ` AND key <= ` + key + ` ORDER BY key LIMIT 1)`
}

// deletePending removes what was sent. A row that was replaced in the meantime stays and is sent again. Its version is
// compared where the row is deleted, as that can happen while this statement waits for the row.
func (s *store) deletePending(ctx context.Context, sent []pending) error {
	keys, versions := make([]string, len(sent)), make([]string, len(sent))
	for i, p := range sent {
		keys[i], versions[i] = p.key, p.version
	}
	_, err := s.exec(ctx, `DELETE FROM storage WHERE ctid = ANY(ARRAY(SELECT `+outboxRow("p.key")+` FROM unnest($2::text[]) p(key)))
AND version = ANY($3::text[])`, outboxCollection, keys, versions)
	return err
}

func (s *store) putAside(ctx context.Context, p pending) error {
	_, err := s.exec(ctx, `
WITH d AS (DELETE FROM storage WHERE ctid = `+outboxRow("$3")+` AND version = $5 RETURNING value, version)
INSERT INTO storage (collection, key, user_id, value, version, read, write)
SELECT $4, $3, $2, d.value, d.version, 0, 0 FROM d ON CONFLICT DO NOTHING`,
		outboxCollection, systemUserID, p.key, rejectedCollection, p.version)
	return err
}

// dropOldOnlineCounts deletes up to 10000 of them, a week's worth. The next call goes on.
func (s *store) dropOldOnlineCounts(ctx context.Context, age time.Duration) (int64, error) {
	return s.exec(ctx, `DELETE FROM storage WHERE ctid = ANY(ARRAY(
	SELECT ctid FROM storage WHERE collection = $1 AND `+ownedBySystem+` AND key >= $2 AND key < $2 || 'z'
	AND create_time < now() - $3::bigint * interval '1 millisecond' ORDER BY key LIMIT 10000))`, outboxCollection, countKeyPrefix, age.Milliseconds())
}

// gapLongerThan tells whether reporting was off for longer than minGap. The gap ended when the lease was taken again,
// which is recorded as gapTo.
func (s *store) gapLongerThan(ctx context.Context, gapFrom int64, minGap time.Duration) (longer bool, err error) {
	ctx, cancelFn := withTimeout(ctx)
	defer cancelFn()
	err = s.db.QueryRowContext(ctx, `SELECT EXISTS (SELECT 1 FROM storage WHERE collection = $1 AND key = $2 AND user_id = $3
AND (value->>'gapFrom')::bigint = $4::bigint AND (value->>'gapTo')::bigint - $4::bigint > $5::bigint)`,
		leaseCollection, leaseKey, systemUserID, gapFrom, minGap.Milliseconds()).Scan(&longer)
	return longer, err
}

// discard looks at the next rows of a collection after the given key, and deletes those last written before gapFrom.
// It returns the key to continue after, or "" at the end. Small steps, because a backlog can be too large for one
// statement to finish in time.
func (s *store) discard(ctx context.Context, collection, after string, gapFrom int64) (deleted int64, next string, err error) {
	ctx, cancelFn := withTimeout(ctx)
	defer cancelFn()
	err = s.db.QueryRowContext(ctx, `
WITH b AS (
	SELECT ctid, key FROM storage WHERE collection = $1 AND `+ownedBySystem+` AND key > $2 ORDER BY key LIMIT $4
), d AS (
	DELETE FROM storage WHERE ctid = ANY(ARRAY(SELECT ctid FROM b))
	AND update_time < to_timestamp($3::bigint / 1000.0) + interval '1 minute' RETURNING 1
)
SELECT (SELECT count(*) FROM d), CASE WHEN count(*) = $4 THEN max(key) ELSE '' END FROM b`,
		collection, after, gapFrom, discardBatch).Scan(&deleted, &next)
	return deleted, next, err
}

// backlog counts what is waiting, up to backlogCountMax. The age is that of the oldest row it counted.
// Without the order PostgreSQL may walk the whole table, players' saves included, until it has found enough rows.
func (s *store) backlog(ctx context.Context) (count int64, oldest time.Duration, err error) {
	ctx, cancelFn := withTimeout(ctx)
	defer cancelFn()
	var seconds float64
	err = s.db.QueryRowContext(ctx, `SELECT count(*), coalesce(extract(epoch FROM now() - min(create_time)), 0)::float8
FROM (SELECT create_time FROM storage WHERE collection = $1 AND `+ownedBySystem+` ORDER BY key LIMIT $2) x`, outboxCollection, backlogCountMax).Scan(&count, &seconds)
	return count, time.Duration(seconds * float64(time.Second)), err
}
