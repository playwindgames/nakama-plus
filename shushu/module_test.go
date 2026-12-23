package shushu

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/doublemo/nakama-common/runtime"
	"github.com/gofrs/uuid/v5"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/stdlib"
)

type testLogger struct {
	mu   sync.Mutex
	logs []string
}

func (l *testLogger) add(level, format string, v []interface{}) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.logs = append(l.logs, level+" "+fmt.Sprintf(format, v...))
}
func (l *testLogger) Debug(f string, v ...interface{})                 { l.add("debug", f, v) }
func (l *testLogger) Info(f string, v ...interface{})                  { l.add("info", f, v) }
func (l *testLogger) Warn(f string, v ...interface{})                  { l.add("warn", f, v) }
func (l *testLogger) Error(f string, v ...interface{})                 { l.add("error", f, v) }
func (l *testLogger) WithField(string, interface{}) runtime.Logger     { return l }
func (l *testLogger) WithFields(map[string]interface{}) runtime.Logger { return l }
func (l *testLogger) Fields() map[string]interface{}                   { return nil }
func (l *testLogger) has(part string) bool {
	l.mu.Lock()
	defer l.mu.Unlock()
	for _, line := range l.logs {
		if strings.Contains(line, part) {
			return true
		}
	}
	return false
}

// receiver stands in for the analytics service. respond decides about one request; nil accepts everything.
type receiver struct {
	*httptest.Server
	mu       sync.Mutex
	requests int
	accepted []map[string]any
	respond  func(records []map[string]any) (status int, body string)
}

func newReceiver(t *testing.T) *receiver {
	r := &receiver{}
	r.Server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		var records []map[string]any
		if err := json.NewDecoder(req.Body).Decode(&records); err != nil {
			t.Errorf("body is not a JSON array: %v", err)
		}
		r.mu.Lock()
		defer r.mu.Unlock()
		r.requests++
		status, body := 200, `{"code":0}`
		if r.respond != nil {
			status, body = r.respond(records)
		}
		if status == 200 && body == `{"code":0}` {
			r.accepted = append(r.accepted, records...)
		}
		w.WriteHeader(status)
		_, _ = w.Write([]byte(body))
	}))
	t.Cleanup(r.Close)
	return r
}

func (r *receiver) set(respond func([]map[string]any) (int, string)) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.respond = respond
}

func (r *receiver) events(name string) []map[string]any {
	r.mu.Lock()
	defer r.mu.Unlock()
	var out []map[string]any
	for _, rec := range r.accepted {
		if d := rec["data"].(map[string]any); d["#event_name"] == name {
			out = append(out, d)
		}
	}
	return out
}

type fixture struct {
	t     *testing.T
	db    *sql.DB
	dsn   *pgx.ConnConfig
	recv  *receiver
	clock time.Time
}

// newFixture creates a schema of its own in the database of TEST_DB_URL, so tests do not see each other's rows.
func newFixture(t *testing.T) *fixture {
	t.Helper()
	url := os.Getenv("TEST_DB_URL")
	if url == "" {
		t.Skip("TEST_DB_URL is not set")
	}
	cc, err := pgx.ParseConfig(url)
	if err != nil {
		t.Fatal(err)
	}
	schema := "shushu_" + strings.ReplaceAll(uuid.Must(uuid.NewV4()).String(), "-", "")
	admin := stdlib.OpenDB(*cc)
	if _, err = admin.Exec("CREATE SCHEMA " + schema); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		_, _ = admin.Exec("DROP SCHEMA " + schema + " CASCADE")
		_ = admin.Close()
	})
	cc.RuntimeParams["search_path"] = schema
	db := stdlib.OpenDB(*cc)
	t.Cleanup(func() { _ = db.Close() })
	if _, err = db.Exec(`CREATE TABLE storage (
		collection VARCHAR(128) NOT NULL, key VARCHAR(128) NOT NULL, user_id UUID NOT NULL, value JSONB NOT NULL DEFAULT '{}',
		version VARCHAR(32) NOT NULL, read SMALLINT NOT NULL DEFAULT 1, write SMALLINT NOT NULL DEFAULT 1,
		create_time TIMESTAMPTZ NOT NULL DEFAULT now(), update_time TIMESTAMPTZ NOT NULL DEFAULT now(),
		PRIMARY KEY (collection, key, user_id))`); err != nil {
		t.Fatal(err)
	}
	return &fixture{t: t, db: db, dsn: cc, recv: newReceiver(t), clock: time.UnixMilli(t0).Truncate(time.Minute).Add(20 * time.Second)}
}

func (f *fixture) module(env map[string]string) (*Module, *testLogger) {
	f.t.Helper()
	full := validEnv(map[string]string{EnvReportURL: f.recv.URL + "/sync_json"})
	for k, v := range env {
		full[k] = v
	}
	c, err := parseConfig(full)
	if err != nil {
		f.t.Fatal(err)
	}
	log := &testLogger{}
	m := newModule(c, Options{Logger: log, Node: "n", DB: *f.dsn, Count: func(string, map[string]string, int64) {}, Gauge: func(string, map[string]string, float64) {}})
	m.now = func() time.Time { return f.clock }
	f.t.Cleanup(func() { _ = m.db.Close() })
	return m, log
}

func (f *fixture) put(collection, key, userID string, value map[string]any) {
	f.t.Helper()
	raw, _ := json.Marshal(value)
	if _, err := f.db.Exec(`INSERT INTO storage (collection, key, user_id, value, version) VALUES ($1, $2, $3, $4::text::jsonb, md5($4::text))
		ON CONFLICT (collection, key, user_id) DO UPDATE SET value = excluded.value, version = excluded.version`,
		collection, key, userID, string(raw)); err != nil {
		f.t.Fatal(err)
	}
}

// online stores a player who was last heard from the given time ago.
func (f *fixture) online(ago time.Duration) (userID, sid string) {
	userID, sid = uuid.Must(uuid.NewV4()).String(), uuid.Must(uuid.NewV4()).String()
	at := f.clock.Add(-ago).UnixMilli()
	f.put(sessionCollection, userID, systemUserID, map[string]any{"sid": sid, "openedAt": at - 100_000, "install": "i", "device": "d1", "platform": "ios", "version": "1.2", "touch": 0})
	f.put("ServerMeta", "LoginSession", userID, map[string]any{"heartbeatAt": at, "acquiredAt": at - 100_000, "released": false})
	f.put("ServerMeta", "CommitMeta", userID, map[string]any{"activeAt": at - 50_000})
	return
}

func (f *fixture) count(collection string) (n int) {
	f.t.Helper()
	if err := f.db.QueryRow("SELECT count(*) FROM storage WHERE collection = $1", collection).Scan(&n); err != nil {
		f.t.Fatal(err)
	}
	return
}

func TestCollectionsSortSessionBeforeOutbox(t *testing.T) {
	// The server sorts writes by collection. This module changes the session row first, so must they, or both deadlock.
	if sessionCollection >= outboxCollection {
		t.Fatal("the session collection must sort before the outbox collection")
	}
}

func TestLogoutIsStoredAndSent(t *testing.T) {
	f := newFixture(t)
	m, _ := f.module(nil)
	gone, sid := f.online(90 * time.Second)
	f.online(10 * time.Second)
	m.sweep()
	if f.count(sessionCollection) != 1 || f.count(outboxCollection) != 1 {
		t.Fatalf("sessions %d outbox %d", f.count(sessionCollection), f.count(outboxCollection))
	}
	m.sendPending()
	m.sendPending()
	got := f.recv.events("logout")
	if len(got) != 1 || f.count(outboxCollection) != 0 {
		t.Fatalf("events %v, left %d", got, f.count(outboxCollection))
	}
	e, p := got[0], got[0]["properties"].(map[string]any)
	left := f.clock.Add(-90 * time.Second)
	taipei := time.FixedZone("", 8*3600)
	const layout = "2006-01-02 15:04:05.000"
	if e["#account_id"] != gone || e["#type"] != "track" || e["#time"] != left.Add(time.Minute).In(taipei).Format(layout) {
		t.Fatalf("event: %v", e)
	}
	if p["session_id"] != sid || p["online_duration"] != 160.0 || p["login_time"] != left.Add(-100*time.Second).In(taipei).Format(layout) ||
		p["region"] != "TW" || p["platform"] != "ios" || p["device_id"] != "d1" || p["app_version"] != "1.2" || p["#zone_offset"] != 8.0 {
		t.Fatalf("properties: %v", p)
	}
	if id, err := uuid.FromString(e["#uuid"].(string)); err != nil || id != eventID("logout", sid) {
		t.Fatalf("#uuid %v", e["#uuid"])
	}
}

func TestDeletedAccountIsLoggedOut(t *testing.T) {
	f := newFixture(t)
	m, _ := f.module(nil)
	userID, _ := f.online(time.Second)
	if _, err := f.db.Exec("DELETE FROM storage WHERE user_id = $1", userID); err != nil {
		t.Fatal(err)
	}
	m.sweep()
	if f.count(outboxCollection) != 1 {
		t.Fatal("no logout for a deleted account")
	}
}

func TestUnreadableLoginSessionDoesNotStopTheSweep(t *testing.T) {
	f := newFixture(t)
	m, _ := f.module(nil)
	broken, _ := f.online(time.Second)
	f.put("ServerMeta", "LoginSession", broken, map[string]any{"heartbeatAt": "soon", "released": "maybe"})
	f.online(90 * time.Second)
	m.sweep()
	if f.count(outboxCollection) != 1 {
		t.Fatalf("outbox %d", f.count(outboxCollection))
	}
}

// A player who comes back between the scan and the delete changed the row; it must survive.
func TestCloseLosesAgainstAConcurrentReturn(t *testing.T) {
	f := newFixture(t)
	m, _ := f.module(nil)
	userID, sid := f.online(90 * time.Second)
	sessions, err := m.store.sessions(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	f.put(sessionCollection, userID, systemUserID, map[string]any{"sid": sid, "openedAt": 1, "touch": 1})
	if closed, err := m.store.closeSession(context.Background(), sessions[0], 5); err != nil || closed {
		t.Fatalf("closed %v, %v", closed, err)
	}
	if f.count(sessionCollection) != 1 || f.count(outboxCollection) != 0 {
		t.Fatal("the returned player was logged out")
	}
}

func TestLockedRowDoesNotStallTheSweep(t *testing.T) {
	f := newFixture(t)
	m, _ := f.module(nil)
	locked, _ := f.online(90 * time.Second)
	f.online(90 * time.Second)
	tx, err := f.db.Begin()
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback()
	if _, err = tx.Exec("UPDATE storage SET version = version WHERE collection = $1 AND key = $2", sessionCollection, locked); err != nil {
		t.Fatal(err)
	}
	start := time.Now()
	m.sweep()
	if d := time.Since(start); d > 2500*time.Millisecond || f.count(outboxCollection) != 1 {
		t.Fatalf("took %s, outbox %d", d, f.count(outboxCollection))
	}
}

func TestOnlyOneNodeLeads(t *testing.T) {
	f := newFixture(t)
	a, _ := f.module(nil)
	b, _ := f.module(nil)
	f.online(time.Second)
	a.sweep()
	b.sweep()
	if !a.leading() || b.leading() {
		t.Fatalf("a %v b %v", a.leading(), b.leading())
	}
	a.releaseLease()
	b.sweep()
	if !b.leading() || a.leading() {
		t.Fatal("the lease was not handed over")
	}
	if _, err := f.db.Exec("UPDATE storage SET value = value || '{\"until\":1}' WHERE collection = $1", leaseCollection); err != nil {
		t.Fatal(err)
	}
	a.sweep()
	if !a.leading() {
		t.Fatal("an expired lease was not taken over")
	}
}

func TestOnlineCount(t *testing.T) {
	f := newFixture(t)
	a, _ := f.module(nil)
	b, _ := f.module(nil)
	f.clock = f.clock.Truncate(time.Minute).Add(time.Second)
	minute := f.clock.Truncate(time.Minute)
	f.online(10 * time.Second)
	f.online(70 * time.Second)
	f.online(200 * time.Second) // Ends in this sweep, so it no longer counts.
	a.sweep()
	a.sweep()
	a.releaseLease()
	b.sweep() // Another node in the same minute must not add a second point.
	b.sendPending()
	ccu := f.recv.events("ccu")
	if len(ccu) != 1 {
		t.Fatalf("points: %v", ccu)
	}
	p := ccu[0]["properties"].(map[string]any)
	at := minute.In(time.FixedZone("", 8*3600)).Format("2006-01-02 15:04:05.000")
	if p["online_count"] != 2.0 || p["region"] != "TW" || p["stat_time"] != at || ccu[0]["#time"] != at ||
		ccu[0]["#distinct_id"] != "ccu-TW" || ccu[0]["#account_id"] != nil {
		t.Fatalf("event: %v", ccu[0])
	}
	// Too late for this minute: leave a hole rather than report a count of another moment.
	f.clock = minute.Add(time.Minute + 16*time.Second)
	b.sweep()
	b.sendPending()
	if len(f.recv.events("ccu")) != 1 {
		t.Fatal("a late point was reported")
	}
}

func TestOutageKeepsEverything(t *testing.T) {
	f := newFixture(t)
	m, _ := f.module(nil)
	for range 3 {
		f.online(90 * time.Second)
	}
	m.sweep()
	for _, status := range []int{500, 401, 429} {
		f.recv.set(func([]map[string]any) (int, string) { return status, "" })
		m.nextSend = time.Time{}
		before := f.recv.requests
		m.sendPending()
		m.sendPending() // Within the pause: nothing is sent.
		if f.recv.requests != before+1 || f.count(outboxCollection) != 3 {
			t.Fatalf("%d: %d requests, %d left", status, f.recv.requests-before, f.count(outboxCollection))
		}
	}
	// A wrong APPID is refused for every single event. That is not the events' fault.
	f.recv.set(func([]map[string]any) (int, string) { return 200, `{"code":-1,"msg":"bad appid"}` })
	m.nextSend = time.Time{}
	m.sendPending()
	if f.count(outboxCollection) != 3 || f.count(rejectedCollection) != 0 {
		t.Fatal("events were put aside although nothing was accepted")
	}
	f.recv.set(nil)
	f.clock = f.clock.Add(6 * time.Minute)
	m.renewLease()
	m.sendPending()
	if len(f.recv.events("logout")) != 3 || f.count(outboxCollection) != 0 {
		t.Fatal("events were lost")
	}
}

func TestBadEventDoesNotBlockTheRest(t *testing.T) {
	f := newFixture(t)
	m, log := f.module(nil)
	bad, _ := f.online(90 * time.Second)
	f.online(90 * time.Second)
	f.online(90 * time.Second)
	m.sweep()
	f.recv.set(func(records []map[string]any) (int, string) {
		for _, r := range records {
			if r["data"].(map[string]any)["#account_id"] == bad {
				return 200, `{"code":-1}`
			}
		}
		return 200, `{"code":0}`
	})
	m.sendPending()
	if len(f.recv.events("logout")) != 2 || f.count(outboxCollection) != 0 || f.count(rejectedCollection) != 1 || !log.has("put aside") {
		t.Fatalf("sent %d left %d aside %d", len(f.recv.events("logout")), f.count(outboxCollection), f.count(rejectedCollection))
	}
}

// The receiver stored the events but the answer was lost: they are sent again under the same #uuid.
func TestRetryKeepsTheEventID(t *testing.T) {
	f := newFixture(t)
	m, _ := f.module(nil)
	f.online(90 * time.Second)
	m.sweep()
	var first string
	f.recv.set(func(r []map[string]any) (int, string) {
		first = r[0]["data"].(map[string]any)["#uuid"].(string)
		return 502, ""
	})
	m.sendPending()
	f.recv.set(nil)
	m.nextSend = time.Time{}
	m.sendPending()
	if got := f.recv.events("logout"); len(got) != 1 || got[0]["#uuid"] != first {
		t.Fatalf("first %s, then %v", first, got)
	}
}

func TestOldOnlineCountsAreDropped(t *testing.T) {
	f := newFixture(t)
	m, _ := f.module(nil)
	f.clock = f.clock.Truncate(time.Minute)
	f.online(200 * time.Second)
	m.sweep()
	if f.count(outboxCollection) != 2 {
		t.Fatal("expected a logout and an online count")
	}
	if _, err := f.db.Exec("UPDATE storage SET create_time = now() - interval '61 minutes'"); err != nil {
		t.Fatal(err)
	}
	f.clock = f.clock.Add(30 * time.Second)
	m.sweep()
	m.sendPending()
	if len(f.recv.events("ccu")) != 0 || len(f.recv.events("logout")) != 1 {
		t.Fatal("a stale online count was sent, or a logout was dropped")
	}
}

// stopReporting makes it look as if the module last ran the given time ago.
func (f *fixture) stopReporting(ago time.Duration) int64 {
	f.t.Helper()
	at := time.Now().Add(-ago).UnixMilli()
	res, err := f.db.Exec("UPDATE storage SET value = value || jsonb_build_object('aliveAt', $1::bigint, 'until', 0) WHERE collection = $2", at, leaseCollection)
	if err != nil {
		f.t.Fatal(err)
	}
	if n, _ := res.RowsAffected(); n != 1 {
		f.t.Fatal("there is no lease")
	}
	if _, err = f.db.Exec("UPDATE storage SET create_time = to_timestamp($1::bigint / 1000.0) WHERE collection IN ($2, $3)", at, sessionCollection, outboxCollection); err != nil {
		f.t.Fatal(err)
	}
	return at
}

func (f *fixture) closedAt(sid string) (at int64) {
	f.t.Helper()
	err := f.db.QueryRow("SELECT (value->>'closedAt')::bigint FROM storage WHERE collection = $1 AND key = $2", outboxCollection, sid).Scan(&at)
	if err != nil && err != sql.ErrNoRows {
		f.t.Fatal(err)
	}
	return
}

func TestReportingWasOffForHours(t *testing.T) {
	f := newFixture(t)
	f.clock = time.Now()
	m, _ := f.module(nil)
	m.sweep()
	stopped := f.stopReporting(5 * time.Hour)
	// Kept playing while reporting was off. The session row was not maintained.
	userID, sid := f.online(time.Second)
	f.put(sessionCollection, userID, systemUserID, map[string]any{"sid": sid, "openedAt": stopped - 60_000})
	other, _ := f.module(nil)
	other.takeOver()
	if got := f.closedAt(sid); got != stopped+60_000 {
		t.Fatalf("closed %d ms after reporting stopped", got-stopped)
	}
}

// A maintenance of a few hours: everybody was gone before it, and their logouts are still wanted.
func TestOutageOfHoursStillReportsLogouts(t *testing.T) {
	f := newFixture(t)
	f.clock = time.Now()
	m, _ := f.module(nil)
	m.sweep()
	f.stopReporting(5 * time.Hour)
	_, sid := f.online(5*time.Hour + time.Minute)
	other, _ := f.module(nil)
	other.takeOver()
	if got, want := f.closedAt(sid), f.clock.Add(-5*time.Hour).UnixMilli(); got != want {
		t.Fatalf("closed %d ms off", got-want)
	}
}

// Off for days: nothing from before may be reported any more, neither open sessions nor events that were waiting.
func TestReportingWasOffForDays(t *testing.T) {
	f := newFixture(t)
	f.clock = time.Now()
	m, _ := f.module(nil)
	f.online(90 * time.Second)
	m.sweep()
	f.online(48*time.Hour + time.Minute)
	f.stopReporting(48 * time.Hour)
	other, log := f.module(nil)
	other.takeOver()
	other.sendPending()
	if f.count(sessionCollection) != 0 || f.count(outboxCollection) != 0 || len(f.recv.events("logout")) != 0 {
		t.Fatalf("sessions %d, waiting %d, sent %v", f.count(sessionCollection), f.count(outboxCollection), f.recv.events("logout"))
	}
	// Two events if the first sweep fell on the start of a minute.
	if !log.has("discarded 1 open sessions and") {
		t.Fatalf("log: %v", log.logs)
	}
	// Only once: what comes afterwards is reported.
	_, sid := f.online(90 * time.Second)
	other.sweep()
	if f.closedAt(sid) == 0 {
		t.Fatal("a new logout was discarded")
	}
}

// The runtime code starts writing as soon as it sees the ready mark, so old rows must be gone by then.
func TestOldRowsAreGoneBeforeReady(t *testing.T) {
	f := newFixture(t)
	f.clock = time.Now()
	m, _ := f.module(nil)
	m.sweep()
	f.online(48*time.Hour + time.Minute)
	f.stopReporting(48 * time.Hour)
	env := validEnv(map[string]string{EnvReportURL: f.recv.URL})
	started, err := New(Options{Logger: &testLogger{}, Env: env, Node: "n", DB: *f.dsn, Count: func(string, map[string]string, int64) {}, Gauge: func(string, map[string]string, float64) {}})
	if err != nil {
		t.Fatal(err)
	}
	left := f.count(sessionCollection)
	started.Shutdown()
	if env[EnvReady] == "" || left != 0 {
		t.Fatalf("ready %q, %d old rows", env[EnvReady], left)
	}
}

func TestStartAndShutdown(t *testing.T) {
	f := newFixture(t)
	env := validEnv(map[string]string{EnvReportURL: f.recv.URL})
	opts := Options{Logger: &testLogger{}, Env: env, Node: "n", DB: *f.dsn, Count: func(string, map[string]string, int64) {}, Gauge: func(string, map[string]string, float64) {}}
	m, err := New(opts)
	if err != nil {
		t.Fatal(err)
	}
	if env[EnvReady] != "60,85" {
		t.Fatalf("%s = %q", EnvReady, env[EnvReady])
	}
	deadline := time.Now().Add(5 * time.Second)
	for !m.leading() && time.Now().Before(deadline) {
		time.Sleep(20 * time.Millisecond)
	}
	if !m.leading() {
		t.Fatal("never took the lease")
	}
	m.Shutdown()
	var until int64
	if err := f.db.QueryRow("SELECT (value->>'until')::bigint FROM storage WHERE collection = $1", leaseCollection).Scan(&until); err != nil || until != 0 {
		t.Fatalf("lease until %d, %v", until, err)
	}
}

func TestDisabledClearsTheReadyMark(t *testing.T) {
	// An operator copying the mark into the configuration must not switch the runtime code on.
	env := map[string]string{EnvReady: "60,85"}
	m, err := New(Options{Logger: &testLogger{}, Env: env})
	if m != nil || err != nil {
		t.Fatalf("%v %v", m, err)
	}
	if _, ok := env[EnvReady]; ok {
		t.Fatal("the ready mark was kept")
	}
}
