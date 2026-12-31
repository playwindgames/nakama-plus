package shushu

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"reflect"
	"strconv"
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

// userSets returns the user properties that were set, in the order they arrived.
func (r *receiver) userSets() (out []map[string]any) {
	r.mu.Lock()
	defer r.mu.Unlock()
	for _, rec := range r.accepted {
		if d := rec["data"].(map[string]any); d["#type"] == "user_set" {
			out = append(out, d)
		}
	}
	return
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
		PRIMARY KEY (collection, key, user_id));
		-- The other indexes of the real table: the planner may pick one of them instead of the primary key.
		CREATE INDEX ON storage (collection, read, key, user_id);
		CREATE INDEX ON storage (collection, read, user_id, key);
		CREATE INDEX ON storage (collection, user_id, read, key);
		CREATE INDEX ON storage (user_id)`); err != nil {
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
	if _, err := f.db.Exec(`INSERT INTO storage (collection, key, user_id, value, version, read, write) VALUES ($1, $2, $3, $4::text::jsonb, md5($4::text), 0, 0)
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

// save stores what the game keeps of a player's role, in the layout of the runtime code.
func (f *fixture) save(userID string) {
	f.put("Property", "Int", userID, map[string]any{"35": 1203, "41": 17, "42": 5, "36": 9})
	f.put("Property", "Long", userID, map[string]any{"1002": 3_000_000_000, "1022": 3_100_000_000})
	f.put("Property", "String", userID, map[string]any{"2005": "\u5c0f\u660e \"x\""})
	f.put("Record", "CurrencyAmountRec", userID, map[string]any{"0": map[string]any{"i": []int{0, 1005690}}, "1": map[string]any{"i": []int{1, 8102}},
		"2": map[string]any{"i": []int{2, 73}}, "7": map[string]any{"i": []int{7, 250}}})
}

// sameProps compares everything that was sent, so a property that is not in the event table fails too.
func sameProps(t *testing.T, got any, want map[string]any) {
	t.Helper()
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("properties\n got %v\nwant %v", got, want)
	}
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
	f.save(gone)
	f.online(10 * time.Second)
	m.sweep()
	if f.count(sessionCollection) != 1 || f.count(outboxCollection) != 2 { // The logout and the user properties.
		t.Fatalf("sessions %d outbox %d", f.count(sessionCollection), f.count(outboxCollection))
	}
	m.sendPending()
	m.sendPending()
	got := f.recv.events("logout")
	if len(got) != 1 || f.count(outboxCollection) != 0 {
		t.Fatalf("events %v, left %d", got, f.count(outboxCollection))
	}
	e := got[0]
	left := f.clock.Add(-90 * time.Second)
	taipei := time.FixedZone("", 8*3600)
	const layout = "2006-01-02 15:04:05.000"
	if e["#account_id"] != gone || e["#type"] != "track" || e["#time"] != left.Add(time.Minute).In(taipei).Format(layout) {
		t.Fatalf("event: %v", e)
	}
	sameProps(t, e["properties"], map[string]any{
		"max_battle_id": 1203.0, "online_time": 160.0, "tmp_power": 3e9, "tmp_gold": 1005690.0, "tmp_diamond": 8102.0, "tmp_stamina": 73.0,
		"role_name": "\u5c0f\u660e \"x\"", "current_level": 17.0,
		"server_id": 1001.0, "platform": 0.0, "total_login_day": 5.0, "#zone_offset": 8.0,
	})
	if id, err := uuid.FromString(e["#uuid"].(string)); err != nil || id != eventID("logout", sid) {
		t.Fatalf("#uuid %v", e["#uuid"])
	}
}

// The values belong to the moment the session ended, however long the event has to wait.
func TestSaveIsReadWhenTheSessionEnds(t *testing.T) {
	f := newFixture(t)
	m, _ := f.module(nil)
	userID, _ := f.online(90 * time.Second)
	f.save(userID)
	m.sweep()
	f.put("Property", "Int", userID, map[string]any{"35": 9999, "41": 99, "42": 99})
	m.sendPending()
	p := f.recv.events("logout")[0]["properties"].(map[string]any)
	if p["max_battle_id"] != 1203.0 || p["current_level"] != 17.0 || p["total_login_day"] != 5.0 {
		t.Fatalf("later values were reported: %v", p)
	}
}

// logOut ends a session of the player that began after the previous one.
func (f *fixture) logOut(m *Module, userID string, gold int) {
	f.t.Helper()
	f.put(sessionCollection, userID, systemUserID, map[string]any{"sid": uuid.Must(uuid.NewV4()).String(), "openedAt": f.clock.Add(-100 * time.Second).UnixMilli()})
	f.put("ServerMeta", "LoginSession", userID, map[string]any{"heartbeatAt": f.clock.Add(-90 * time.Second).UnixMilli()})
	f.put("Property", "Int", userID, map[string]any{"41": 2})
	f.put("Record", "CurrencyAmountRec", userID, map[string]any{"0": map[string]any{"i": []int{0, gold}}})
	m.takeOver()
}

func TestLogoutSetsUserProperties(t *testing.T) {
	f := newFixture(t)
	m, _ := f.module(nil)
	userID, sid := f.online(90 * time.Second)
	f.save(userID)
	f.online(90 * time.Second) // Without a role there is nothing to set.
	m.sweep()
	m.sendPending()
	got := f.recv.userSets()
	if len(got) != 1 || f.count(outboxCollection) != 0 {
		t.Fatalf("set %v, left %d", got, f.count(outboxCollection))
	}
	logout := f.recv.events("logout")
	if logout[0]["#account_id"] != userID {
		logout[0] = logout[1]
	}
	if !reflect.DeepEqual(got[0], map[string]any{
		"#type": "user_set", "#account_id": userID, "#time": logout[0]["#time"], "#uuid": eventID("user", sid).String(),
		"properties": map[string]any{"tmp_gold": 1005690.0, "tmp_diamond": 8102.0, "tmp_stamina": 73.0},
	}) {
		t.Fatalf("record: %v", got[0])
	}
}

// The receiver was away while the player logged out twice: only the later values may be set.
func TestLateUserPropertiesDoNotOverwriteNewer(t *testing.T) {
	f := newFixture(t)
	m, _ := f.module(nil)
	userID := uuid.Must(uuid.NewV4()).String()
	f.logOut(m, userID, 1)
	f.logOut(m, userID, 2)
	m.sendPending()
	got := f.recv.userSets()
	if len(f.recv.events("logout")) != 2 || len(got) != 1 || got[0]["properties"].(map[string]any)["tmp_gold"] != 2.0 {
		t.Fatalf("logouts %d, set %v", len(f.recv.events("logout")), got)
	}
}

// The player logs out again while the earlier values are on their way.
func TestUserPropertiesChangedWhileSending(t *testing.T) {
	f := newFixture(t)
	m, _ := f.module(nil)
	userID := uuid.Must(uuid.NewV4()).String()
	f.logOut(m, userID, 1)
	first := true
	f.recv.set(func([]map[string]any) (int, string) {
		if first {
			first = false
			f.logOut(m, userID, 2)
		}
		return 200, `{"code":0}`
	})
	m.sendPending()
	got := f.recv.userSets()
	if len(got) != 2 || got[1]["properties"].(map[string]any)["tmp_gold"] != 2.0 || f.count(outboxCollection) != 0 {
		t.Fatalf("set %v, left %d", got, f.count(outboxCollection))
	}
}

// The earlier values are refused while the player logs out again. Only what was refused may be put aside.
func TestRefusedUserPropertiesDoNotTakeNewerOnesAlong(t *testing.T) {
	f := newFixture(t)
	m, _ := f.module(nil)
	userID := uuid.Must(uuid.NewV4()).String()
	f.logOut(m, userID, 1)
	again := false
	f.recv.set(func(records []map[string]any) (int, string) {
		for _, r := range records {
			d := r["data"].(map[string]any)
			if d["#type"] != "user_set" || d["properties"].(map[string]any)["tmp_gold"] != 1.0 {
				continue
			}
			if len(records) == 1 && !again {
				again = true
				f.logOut(m, userID, 2)
			}
			return 200, `{"code":-1}`
		}
		return 200, `{"code":0}`
	})
	m.sendPending()
	if got := f.recv.userSets(); !again || len(got) != 1 || got[0]["properties"].(map[string]any)["tmp_gold"] != 2.0 || f.count(outboxCollection) != 0 {
		t.Fatalf("set %v, left %d", got, f.count(outboxCollection))
	}
}

func TestUserPropertiesCanBeSwitchedOff(t *testing.T) {
	f := newFixture(t)
	m, _ := f.module(map[string]string{EnvPropNames: "user.gold=,user.diamond=,user.stamina="})
	f.logOut(m, uuid.Must(uuid.NewV4()).String(), 1)
	m.sendPending()
	if len(f.recv.userSets()) != 0 || len(f.recv.events("logout")) != 1 || f.count(outboxCollection) != 0 {
		t.Fatalf("set %v, left %d", f.recv.userSets(), f.count(outboxCollection))
	}
}

func TestLogoutWithoutARole(t *testing.T) {
	f := newFixture(t)
	m, _ := f.module(nil)
	f.online(90 * time.Second)
	m.sweep()
	m.sendPending()
	sameProps(t, f.recv.events("logout")[0]["properties"], map[string]any{"online_time": 160.0, "server_id": 1001.0, "platform": 0.0, "#zone_offset": 8.0})
}

// The game stores nothing for a stage never passed or a currency never owned, and reads that as 0.
func TestLogoutOfANewRole(t *testing.T) {
	f := newFixture(t)
	m, _ := f.module(nil)
	userID, _ := f.online(90 * time.Second)
	f.put("Property", "Int", userID, map[string]any{"41": 1})
	f.put("Record", "CurrencyAmountRec", userID, map[string]any{"0": map[string]any{"i": []int{0, 5}}})
	m.sweep()
	m.sendPending()
	sameProps(t, f.recv.events("logout")[0]["properties"], map[string]any{
		"max_battle_id": 0.0, "current_level": 1.0, "tmp_gold": 5.0, "tmp_diamond": 0.0, "tmp_stamina": 0.0,
		"online_time": 160.0, "server_id": 1001.0, "platform": 0.0, "#zone_offset": 8.0,
	})
}

func TestUnreadableSaveStillLogsOut(t *testing.T) {
	f := newFixture(t)
	m, _ := f.module(nil)
	userID, _ := f.online(90 * time.Second)
	f.put("Property", "Int", userID, map[string]any{"35": "x", "41": 3, "42": []int{1}})
	f.put("Property", "String", userID, map[string]any{"2005": 7})
	f.put("Record", "CurrencyAmountRec", userID, map[string]any{"0": 5, "1": map[string]any{"i": "x"}})
	m.sweep()
	m.sendPending()
	got := f.recv.events("logout")
	if len(got) != 1 {
		t.Fatalf("events: %v", got)
	}
	p := got[0]["properties"].(map[string]any)
	if _, ok := p["max_battle_id"]; ok || p["role_name"] != nil || p["total_login_day"] != nil || p["current_level"] != 3.0 {
		t.Fatalf("properties: %v", p)
	}
}

func TestPlatformNumbers(t *testing.T) {
	c, err := parseConfig(validEnv(nil))
	if err != nil {
		t.Fatal(err)
	}
	for name, want := range map[string]int{"ios": 0, "android": 1, "pc": 2, "": 99, "web": 99} {
		r, err := c.record([]byte(`{"kind":"logout","sid":"s","uid":"u","openedAt":1,"closedAt":2,"platform":"` + name + `"}`))
		if err != nil {
			t.Fatal(err)
		}
		if got := r["data"].(map[string]any)["properties"].(map[string]any)["platform"]; got != want {
			t.Errorf("%q: %v", name, got)
		}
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
	ccu := f.recv.events("concurrent_connected_users")
	if len(ccu) != 1 {
		t.Fatalf("points: %v", ccu)
	}
	at := minute.In(time.FixedZone("", 8*3600)).Format("2006-01-02 15:04:05.000")
	sameProps(t, ccu[0]["properties"], map[string]any{
		"onlinecnt": 2.0, "country": "TW", "ccu_unixtime": float64(minute.Unix()), "server_id": 1001.0, "#zone_offset": 8.0,
	})
	if ccu[0]["#time"] != at ||
		ccu[0]["#distinct_id"] != "ccu-TW" || ccu[0]["#account_id"] != nil {
		t.Fatalf("event: %v", ccu[0])
	}
	// Too late for this minute: leave a hole rather than report a count of another moment.
	f.clock = minute.Add(time.Minute + 16*time.Second)
	b.sweep()
	b.sendPending()
	if len(f.recv.events("concurrent_connected_users")) != 1 {
		t.Fatal("a late point was reported")
	}
}

func TestOnlineCountTimeInMilliseconds(t *testing.T) {
	c, err := parseConfig(validEnv(map[string]string{EnvCCUTimeUnit: "ms"}))
	if err != nil {
		t.Fatal(err)
	}
	r, err := c.record([]byte(`{"kind":"ccu","region":"TW","minute":1800000000000,"count":0}`))
	if err != nil {
		t.Fatal(err)
	}
	p := r["data"].(map[string]any)["properties"].(map[string]any)
	if p["ccu_unixtime"] != int64(1800000000000) || p["onlinecnt"] != 0 {
		t.Fatalf("properties: %v", p)
	}
}

// What an alarm watches: failures in a row, back to 0 with the first success.
func TestConsecutiveFailuresAreCounted(t *testing.T) {
	f := newFixture(t)
	m, log := f.module(nil)
	gauge := -1.0
	m.gauge = func(name string, _ map[string]string, v float64) {
		if name == "shushu_send_failures_in_a_row" {
			gauge = v
		}
	}
	f.online(90 * time.Second)
	m.sweep()
	f.recv.set(func([]map[string]any) (int, string) { return 500, "" })
	for want := 1.0; want <= 3; want++ {
		m.nextSend = time.Time{}
		m.sendPending()
		if gauge != want {
			t.Fatalf("gauge %v, want %v", gauge, want)
		}
	}
	if !log.has("3 times in a row") {
		t.Fatalf("log: %v", log.logs)
	}
	f.recv.set(nil)
	m.nextSend = time.Time{}
	m.sendPending()
	if gauge != 0 || !log.has("works again after 3 failures") {
		t.Fatalf("gauge %v, log %v", gauge, log.logs)
	}
	// A node that no longer leads does not send, so its count must not keep an alarm going.
	f.online(90 * time.Second)
	f.recv.set(func([]map[string]any) (int, string) { return 500, "" })
	m.sweep()
	m.sendPending()
	m.releaseLease()
	m.sendPending()
	if gauge != 0 {
		t.Fatalf("gauge %v on a node that does not lead", gauge)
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

// After an outage more logouts wait than fit into a batch, and the receiver knows no logouts. Everything else must still
// arrive: a batch holds events of every kind, which is also how a refused kind is told from a wrong configuration.
func TestRefusedKindDoesNotBlockTheOthers(t *testing.T) {
	f := newFixture(t)
	m, _ := f.module(nil)
	m.takeOver()
	f.fill(3*sendBatch, f.clock.UnixMilli())
	if _, err := m.store.addOnlineCount(m.ctx, "TW", f.clock.Truncate(time.Minute).UnixMilli(), 5); err != nil {
		t.Fatal(err)
	}
	userID := uuid.Must(uuid.NewV4()).String()
	f.put(outboxCollection, userKeyPrefix+userID, systemUserID, map[string]any{"kind": "user", "sid": "s", "uid": userID, "closedAt": 2, "save": map[string]any{"level": 1}})
	f.recv.set(func(records []map[string]any) (int, string) {
		for _, r := range records {
			if r["data"].(map[string]any)["#event_name"] == "logout" {
				return 200, `{"code":-1}`
			}
		}
		return 200, `{"code":0}`
	})
	m.sendPending()
	if len(f.recv.events("concurrent_connected_users")) != 1 || len(f.recv.userSets()) != 1 || f.count(rejectedCollection) == 0 {
		t.Fatalf("counts %d, user properties %d, put aside %d", len(f.recv.events("concurrent_connected_users")), len(f.recv.userSets()), f.count(rejectedCollection))
	}
}

func TestBatchIsFilledWithWhatThereIs(t *testing.T) {
	f := newFixture(t)
	m, _ := f.module(nil)
	f.fill(2*sendBatch, f.clock.UnixMilli())
	for _, want := range []int{sendBatch, sendBatch, 0} {
		batch, err := m.store.pending(m.ctx, sendBatch)
		if err != nil || len(batch) != want {
			t.Fatalf("%d events, want %d, %v", len(batch), want, err)
		}
		if err := m.store.deletePending(m.ctx, batch); err != nil {
			t.Fatal(err)
		}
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
	if len(f.recv.events("concurrent_connected_users")) != 0 || len(f.recv.events("logout")) != 1 {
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
	if _, err = f.db.Exec("UPDATE storage SET create_time = to_timestamp($1::bigint / 1000.0), update_time = to_timestamp($1::bigint / 1000.0) WHERE collection IN ($2, $3)", at, sessionCollection, outboxCollection); err != nil {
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

// fill adds logouts that have been waiting since before reporting was switched off.
func (f *fixture) fill(n int, at int64) {
	f.t.Helper()
	if _, err := f.db.Exec(`INSERT INTO storage (collection, key, user_id, value, version, read, write, create_time, update_time)
		SELECT $1, md5(i::text), $2, jsonb_build_object('kind', 'logout', 'uid', 'u' || i, 'sid', md5(i::text), 'openedAt', 1, 'closedAt', 2),
		md5(i::text), 0, 0, to_timestamp($3::bigint / 1000.0), to_timestamp($3::bigint / 1000.0) FROM generate_series(1, $4::int) i`,
		outboxCollection, systemUserID, at, n); err != nil {
		f.t.Fatal(err)
	}
}

// More than one pass can delete: every pass has to get further, and nothing may be sent or ended before all is gone.
func TestLargeBacklogIsDiscardedInSteps(t *testing.T) {
	f := newFixture(t)
	f.clock = time.Now()
	m, _ := f.module(nil)
	m.sweep()
	f.fill(3*discardBatch, f.stopReporting(48*time.Hour))
	other, _ := f.module(nil)
	other.discardBudget = 0 // One step in each pass.
	left := f.count(outboxCollection)
	for pass := 0; ; pass++ {
		_, ok := other.takeOver()
		other.sendPending()
		if len(f.recv.events("logout")) != 0 {
			t.Fatal("an old logout was sent")
		}
		if ok {
			break
		}
		now := f.count(outboxCollection)
		if now >= left && now != 0 || pass > 10 {
			t.Fatalf("pass %d left %d of %d", pass, now, left)
		}
		left = now
	}
	if n := f.count(outboxCollection); n != 0 {
		t.Fatalf("%d old rows are left", n)
	}
	f.online(90 * time.Second)
	other.sweep()
	other.sendPending()
	if len(f.recv.events("logout")) != 1 {
		t.Fatal("a new logout was not sent")
	}
}

// The row of a player's user properties can be older than what it holds.
// pagesRead returns how many index pages statements on the storage table have read so far. A lookup in an index that
// does not start with what is looked for returns one row, after going through all of them.
func (f *fixture) pagesRead(dbs ...*sql.DB) (n int64) {
	f.t.Helper()
	f.rowsRead(dbs...)
	if err := f.db.QueryRow(`SELECT idx_blks_hit + idx_blks_read FROM pg_statio_user_tables WHERE relid = 'storage'::regclass`).Scan(&n); err != nil {
		f.t.Fatal(err)
	}
	return n
}

// rowsRead returns how many rows statements on the storage table have read so far.
func (f *fixture) rowsRead(dbs ...*sql.DB) (n int64) {
	f.t.Helper()
	for _, db := range dbs { // Counters of a connection only become visible once it flushes them.
		if _, err := db.Exec("SELECT pg_stat_force_next_flush()"); err != nil {
			f.t.Fatal(err)
		}
	}
	if err := f.db.QueryRow(`SELECT (SELECT coalesce(sum(idx_tup_read), 0) FROM pg_stat_user_indexes WHERE relid = 'storage'::regclass)
		+ (SELECT seq_tup_read FROM pg_stat_user_tables WHERE relid = 'storage'::regclass)`).Scan(&n); err != nil {
		f.t.Fatal(err)
	}
	return n
}

// Reading and deleting a batch must not get slower with the size of the backlog, whatever plan PostgreSQL would like:
// it can switch to a generic one after a few executions, and does not know about a backlog that grew since the last
// ANALYZE. Set TEST_BACKLOG=1000000 to see the times of a really large one.
func TestBatchesReadOnlyTheirOwnRows(t *testing.T) {
	backlog, batches, limit := 30000, 30, 50
	if v, _ := strconv.Atoi(os.Getenv("TEST_BACKLOG")); v > 0 {
		backlog = v
	}
	for _, analyzed := range []string{"now", "before the backlog", "when empty"} {
		t.Run("analyzed "+analyzed, func(t *testing.T) {
			f := newFixture(t)
			exec := func(q string) {
				t.Helper()
				if _, err := f.db.Exec(q); err != nil {
					t.Fatal(err)
				}
			}
			exec("ALTER TABLE storage SET (autovacuum_enabled = false)")
			if analyzed == "when empty" {
				exec("ANALYZE storage")
			}
			exec(`INSERT INTO storage (collection, key, user_id, version) SELECT 'Property', 'k' || i % 10, md5((i / 10)::text)::uuid, '' FROM generate_series(1, 20000) i`)
			if analyzed == "before the backlog" {
				exec("ANALYZE storage")
			}
			f.fill(backlog, time.Now().Add(-time.Hour).UnixMilli())
			exec(`INSERT INTO storage (collection, key, user_id, value, version, read, write)
				SELECT 'OnlineSessionOutbox', p || i, '` + systemUserID + `', '{}', '', 0, 0 FROM generate_series(1, 5000) i, unnest(ARRAY['ccu-', 'user-']) p`)
			if analyzed == "now" {
				exec("ANALYZE storage")
			}
			m, _ := f.module(nil)
			m.db.SetMaxOpenConns(1) // Prepared statements belong to a connection.
			ctx, before := context.Background(), f.rowsRead(m.db)
			pagesBefore := f.pagesRead(f.db, m.db) // Including f.db: what filling the table read must not be counted later.
			var slowest time.Duration
			timed := func(what string, fn func() error) {
				t.Helper()
				start := time.Now()
				if err := fn(); err != nil {
					t.Fatalf("%s: %v", what, err)
				}
				slowest = max(slowest, time.Since(start))
			}
			for i := range batches {
				var got []pending
				timed(fmt.Sprintf("read %d", i), func() (err error) { got, err = m.store.pending(ctx, limit); return err })
				kinds := map[string]int{}
				for _, p := range got {
					kind, _, _ := strings.Cut(p.key, "-")
					if kind != "ccu" && kind != "user" {
						kind = "logout"
					}
					kinds[kind]++
				}
				if len(got) != limit || kinds["ccu"] < limit/3 || kinds["user"] < limit/3 || kinds["logout"] < limit/3 {
					t.Fatalf("batch %d has %v", i, kinds)
				}
				timed(fmt.Sprintf("delete %d", i), func() error { return m.store.deletePending(ctx, got) })
			}
			if pages, most := f.pagesRead(m.db)-pagesBefore, int64(batches*limit*10); pages > most {
				t.Errorf("%d batches read %d index pages, want at most %d", batches, pages, most)
			}
			for i := range batches {
				timed(fmt.Sprintf("count %d", i), func() error {
					n, oldest, err := m.store.backlog(ctx)
					if err == nil && (n != backlogCountMax || oldest < time.Hour) {
						return fmt.Errorf("%d waiting, the oldest for %v", n, oldest)
					}
					return err
				})
			}
			// Two reads of every kind of row, and deleted rows the index still points to: they stay while another transaction runs.
			read, most := f.rowsRead(m.db)-before, int64(batches*(limit*20+backlogCountMax)*3/2)
			if read > most {
				t.Errorf("%d batches read %d rows, want at most %d", batches, read, most)
			}
			if left, want := f.count(outboxCollection), backlog+10000-batches*limit; left != want {
				t.Fatalf("%d rows are left, want %d", left, want)
			}
			t.Logf("%d rows read, slowest statement %v", read, slowest)

			slowest, pagesBefore = 0, f.pagesRead(m.db)
			aside, err := m.store.pending(ctx, batches)
			if err != nil {
				t.Fatal(err)
			}
			for i, p := range aside {
				timed(fmt.Sprintf("put aside %d", i), func() error { return m.store.putAside(ctx, p) })
			}
			timed("drop old counts", func() error { _, err := m.store.dropOldOnlineCounts(ctx, time.Hour); return err })
			if pages, most := f.pagesRead(m.db)-pagesBefore, int64(batches*100); pages > most {
				t.Errorf("putting %d rows aside read %d index pages, want at most %d", batches, pages, most)
			}
			if left, want := f.count(rejectedCollection), batches; left != want {
				t.Fatalf("%d rows were put aside, want %d", left, want)
			}
			t.Logf("put aside, slowest statement %v", slowest)

			// Discarding all of it reads every row a few times at most, not once more in every step.
			slowest, before = 0, f.rowsRead(m.db)
			for after, i := "", 0; i == 0 || after != ""; i++ {
				timed(fmt.Sprintf("discard %d", i), func() (err error) {
					_, after, err = m.store.discard(ctx, outboxCollection, after, time.Now().UnixMilli())
					return err
				})
			}
			read, most = f.rowsRead(m.db)-before, int64(4*(backlog+10000))
			if read > most {
				t.Errorf("discarding read %d rows, want at most %d", read, most)
			}
			t.Logf("discarded, %d rows read, slowest statement %v", read, slowest)
			if left := f.count(outboxCollection); left != 0 {
				t.Errorf("%d rows are left", left)
			}
		})
	}
}

// The online query runs every few seconds. Right after a restore, a major upgrade or on a new database there are no
// statistics yet; the query must look players up one by one even then instead of reading all of them for each session.
func TestOnlineQueryReadsOnlyTheOnlinePlayers(t *testing.T) {
	const players, online = 20000, 1000
	for _, analyzed := range []string{"never", "when empty", "now"} {
		t.Run("analyzed "+analyzed, func(t *testing.T) {
			f := newFixture(t)
			exec := func(q string) {
				t.Helper()
				if _, err := f.db.Exec(q); err != nil {
					t.Fatal(err)
				}
			}
			exec("ALTER TABLE storage SET (autovacuum_enabled = false)")
			if analyzed == "when empty" {
				exec("ANALYZE storage")
			}
			exec(fmt.Sprintf(`INSERT INTO storage (collection, key, user_id, value, version)
				SELECT 'ServerMeta', k, md5(i::text)::uuid, jsonb_build_object('heartbeatAt', i, 'activeAt', i), ''
				FROM generate_series(1, %d) i, unnest(ARRAY['LoginSession', 'CommitMeta']) k`, players))
			// The last session belongs to a player who no longer exists.
			exec(fmt.Sprintf(`INSERT INTO storage (collection, key, user_id, value, version, read, write)
				SELECT 'OnlineSession', md5(i::text)::uuid::text, '%s', '{"openedAt": 1}', 'v', 0, 0
				FROM generate_series(%d, %d) i`, systemUserID, players-online+2, players+1))
			if analyzed == "now" {
				exec("ANALYZE storage")
			}
			m, _ := f.module(nil)
			m.db.SetMaxOpenConns(1)
			before, start := f.rowsRead(m.db), time.Now()
			got, err := m.store.sessions(context.Background())
			if err != nil {
				t.Fatalf("after %v: %v", time.Since(start), err)
			}
			took := time.Since(start)
			gone := 0
			for _, one := range got {
				if one.gone {
					gone++
				} else if one.heartbeatAt == 0 || one.heartbeatAt != one.activeAt {
					t.Fatalf("session of %s has heartbeat %d and activity %d", one.userID, one.heartbeatAt, one.activeAt)
				}
			}
			if len(got) != online || gone != 1 {
				t.Fatalf("%d sessions, %d without a player, want %d and 1", len(got), gone, online)
			}
			read := f.rowsRead(m.db) - before
			// With statistics, reading all players once is a good plan too.
			if most := int64(2*players + 5*online); read > most {
				t.Errorf("read %d rows, want at most %d", read, most)
			}
			t.Logf("%d rows read in %v", read, took)
		})
	}
}

// A logout can replace the row of a player while the delete of what was sent waits for that row. The new values stay.
func TestDeleteKeepsRowReplacedWhileWaiting(t *testing.T) {
	f := newFixture(t)
	m, _ := f.module(nil)
	ctx := context.Background()
	// Large enough for PostgreSQL to go straight to the rows, as it does in a real database, rather than read all.
	if _, err := f.db.Exec("INSERT INTO storage (collection, key, user_id, version) SELECT 'Property', 'k' || i, $1, '' FROM generate_series(1, 20000) i", systemUserID); err != nil {
		t.Fatal(err)
	}
	if _, err := f.db.Exec("ANALYZE storage"); err != nil {
		t.Fatal(err)
	}
	for _, key := range []string{"user-a", "user-b"} {
		if _, err := f.db.Exec("INSERT INTO storage (collection, key, user_id, version) VALUES ($1, $2::text, $3, 'old-' || $2::text)", outboxCollection, key, systemUserID); err != nil {
			t.Fatal(err)
		}
	}
	sent, err := m.store.pending(ctx, 10)
	if err != nil || len(sent) != 2 {
		t.Fatalf("%d rows, %v", len(sent), err)
	}
	tx, err := f.db.Begin()
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = tx.Rollback() }()
	if _, err = tx.Exec("UPDATE storage SET version = 'new' WHERE key = 'user-a'"); err != nil {
		t.Fatal(err)
	}
	done := make(chan error, 1)
	go func() { done <- m.store.deletePending(ctx, sent) }()
	for waiting := false; !waiting; time.Sleep(10 * time.Millisecond) {
		select {
		case err := <-done:
			t.Fatalf("the delete did not wait: %v", err)
		default:
		}
		if err = f.db.QueryRow("SELECT EXISTS (SELECT 1 FROM pg_stat_activity WHERE application_name = 'nakama-shushu' AND wait_event_type = 'Lock' AND datname = current_database())").Scan(&waiting); err != nil {
			t.Fatal(err)
		}
	}
	if err = tx.Commit(); err != nil {
		t.Fatal(err)
	}
	if err = <-done; err != nil {
		t.Fatal(err)
	}
	var left string
	if err = f.db.QueryRow("SELECT string_agg(key || ' ' || version, ',') FROM storage WHERE collection = $1", outboxCollection).Scan(&left); err != nil || left != "user-a new" {
		t.Errorf("left %q, %v", left, err)
	}
}

func TestDiscardKeepsUserPropertiesReplacedAfterwards(t *testing.T) {
	f := newFixture(t)
	f.clock = time.Now()
	m, _ := f.module(nil)
	userID := uuid.Must(uuid.NewV4()).String()
	f.logOut(m, userID, 1)
	f.stopReporting(48 * time.Hour)
	if _, err := f.db.Exec("UPDATE storage SET update_time = now() WHERE key = $1", userKeyPrefix+userID); err != nil {
		t.Fatal(err)
	}
	other, _ := f.module(nil)
	other.takeOver()
	if n := f.count(outboxCollection); n != 1 {
		t.Fatalf("%d rows are left", n)
	}
}

// The header can be a credential. It must not follow a redirect to another address.
func TestRedirectIsNotFollowed(t *testing.T) {
	f := newFixture(t)
	reached := false
	elsewhere := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		reached = true
		_, _ = w.Write([]byte(`{"code":0}`))
	}))
	defer elsewhere.Close()
	redirect := httptest.NewServer(http.RedirectHandler(elsewhere.URL, http.StatusTemporaryRedirect))
	defer redirect.Close()
	m, _ := f.module(map[string]string{EnvReportURL: redirect.URL, EnvHeader: "X-Key: k"})
	f.online(90 * time.Second)
	m.sweep()
	m.sendPending()
	if reached || f.count(outboxCollection) == 0 || m.failures != 1 {
		t.Fatalf("reached %v, left %d, failures %d", reached, f.count(outboxCollection), m.failures)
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
