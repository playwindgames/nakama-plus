package flowlog

import (
	"context"
	"errors"
	"fmt"
	"math/rand"
	"net"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/doublemo/nakama-common/api"
	"github.com/doublemo/nakama-common/runtime"
)

type testLogger struct{}

func (testLogger) Debug(string, ...interface{})                       {}
func (testLogger) Info(string, ...interface{})                        {}
func (testLogger) Warn(string, ...interface{})                        {}
func (testLogger) Error(string, ...interface{})                       {}
func (l testLogger) WithField(string, interface{}) runtime.Logger     { return l }
func (l testLogger) WithFields(map[string]interface{}) runtime.Logger { return l }
func (testLogger) Fields() map[string]interface{}                     { return nil }

// recordingLogger keeps messages of level info and above.
type recordingLogger struct {
	testLogger
	mu   sync.Mutex
	info []string
	warn []string
}

func (l *recordingLogger) Info(format string, v ...interface{}) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.info = append(l.info, fmt.Sprintf(format, v...))
}

func (l *recordingLogger) Warn(format string, v ...interface{}) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.warn = append(l.warn, fmt.Sprintf(format, v...))
}

type liveSession struct {
	userID string
	vars   map[string]string
}

type harness struct {
	t        *testing.T
	m        *Module
	mu       sync.Mutex
	now      time.Time
	sessions map[string]liveSession // By session ID.
	lines    []string
	counts   map[string]int64
	writeErr error
}

// 2026-12-18 12:00:00 UTC = 20:00:00 in Taipei.
var testStart = time.Date(2026, 12, 18, 12, 0, 0, 0, time.UTC)

func newHarness(t *testing.T, env map[string]string) *harness {
	t.Helper()
	h := &harness{t: t, now: testStart, sessions: map[string]liveSession{}, counts: map[string]int64{}}
	full := map[string]string{EnvUDPAddr: "127.0.0.1:9"}
	for k, v := range env {
		full[k] = v
	}
	c, err := parseConfig(full)
	if err != nil {
		t.Fatal(err)
	}
	h.m = newModule(c, Options{
		Logger: testLogger{},
		RangeSessions: func(fn func(string, map[string]string) bool) {
			h.mu.Lock()
			defer h.mu.Unlock()
			for _, s := range h.sessions {
				if !fn(s.userID, s.vars) {
					return
				}
			}
		},
		Count: func(name string, tags map[string]string, delta int64) {
			h.mu.Lock()
			defer h.mu.Unlock()
			h.counts[name+"/"+tags["table"]] += delta
		},
	})
	h.m.now = func() time.Time { return h.now }
	h.m.nextOnline = nextBoundary(h.now, c.onlineInterval)
	h.m.write = func(b []byte) error {
		h.mu.Lock()
		defer h.mu.Unlock()
		if h.writeErr != nil {
			return h.writeErr
		}
		h.lines = append(h.lines, string(b))
		return nil
	}
	close(h.m.doneCh) // The loop is not running; tests call tick directly.
	return h
}

func (h *harness) connect(sid, userID string) { h.sessions[sid] = liveSession{userID: userID} }
func (h *harness) disconnect(sid string)      { delete(h.sessions, sid) }
func (h *harness) advance(d time.Duration)    { h.now = h.now.Add(d); h.m.tick(h.now) }
func (h *harness) event(props map[string]string) {
	h.m.OnEvent(context.Background(), nil, &api.Event{Name: EventName, Properties: props})
}

func loginProps(userID, name string) map[string]string {
	return map[string]string{
		PropLine: "PlayerLogin|srv|2026-12-18 20:00:00|" + userID + "|" + name + "|1797595200", PropCols: "6",
		PropUserID: userID, PropTimeCol: "2", PropTimekeyCol: "5", PropPlatform: "ios",
	}
}

func (h *harness) login(userID string) { h.event(loginProps(userID, "Nina")) }

// take returns the lines of one table and forgets everything sent so far.
func (h *harness) take(table string) []string {
	var out []string
	for _, l := range h.lines {
		if strings.HasPrefix(l, table+"|") {
			out = append(out, l)
		}
	}
	h.lines = nil
	return out
}

func (h *harness) expect(table string, want ...string) {
	h.t.Helper()
	if got := h.take(table); strings.Join(got, "\n") != strings.Join(want, "\n") {
		h.t.Fatalf("%s lines:\n got %q\nwant %q", table, got, want)
	}
}

func TestConfig(t *testing.T) {
	if c, err := parseConfig(map[string]string{EnvTimezone: "nope"}); c != nil || err != nil {
		t.Fatalf("no address must disable the module, got %v %v", c, err)
	}
	c, err := parseConfig(map[string]string{EnvUDPAddr: " log.example:9000 "})
	if err != nil || c.addr != "log.example:9000" || c.onlineInterval != time.Minute || c.reconnectWindow != time.Minute || c.shutdownTimeout != 5*time.Second || c.location.String() != "Asia/Taipei" {
		t.Fatalf("unexpected defaults: %+v %v", c, err)
	}
	for _, tc := range []struct{ key, value string }{
		{EnvUDPAddr, "log.example"}, {EnvUDPAddr, ":9000"}, {EnvUDPAddr, "h:0"}, {EnvUDPAddr, "h:65536"}, {EnvUDPAddr, "h:udp"},
		{EnvOnlineInterval, "0"}, {EnvOnlineInterval, "60s"}, {EnvReconnectWindow, "0"}, {EnvChannels, "Guest,a|b"}, {EnvShutdownTimeout, "61"}, {EnvRegisterNumInterval, "9"}, {EnvRegisterNumNodes, "*,n1"}, {EnvTimezone, "Asia/Nowhere"},
	} {
		env := map[string]string{EnvUDPAddr: "h:1"}
		env[tc.key] = tc.value
		if _, err := parseConfig(env); err == nil || !strings.Contains(err.Error(), tc.key) {
			t.Errorf("%s=%q: error must name the key, got %v", tc.key, tc.value, err)
		}
	}
}

func TestNewDisabledWithoutAddress(t *testing.T) {
	if m, err := New(Options{Logger: testLogger{}}); m != nil || err != nil {
		t.Fatalf("got %v %v", m, err)
	}
}

func TestUnresolvableAddressDoesNotBlockStartup(t *testing.T) {
	counts := map[string]int64{}
	var mu sync.Mutex
	m, err := New(Options{Logger: testLogger{}, Env: map[string]string{EnvUDPAddr: "flowlog.invalid:9000"},
		RangeSessions: func(func(string, map[string]string) bool) {},
		Count:         func(n string, _ map[string]string, d int64) { mu.Lock(); counts[n] += d; mu.Unlock() }})
	if err != nil {
		t.Fatal(err)
	}
	m.OnEvent(context.Background(), nil, &api.Event{Name: EventName, Properties: map[string]string{PropLine: "PlayerRegister|a"}})
	m.Shutdown(context.Background())
	mu.Lock()
	defer mu.Unlock()
	if counts[metricSendErrors] != 1 {
		t.Fatalf("unsent line must be counted: %v", counts)
	}
}

func TestLoginThenLogoutAfterWindow(t *testing.T) {
	h := newHarness(t, nil)
	h.connect("s1", "u1")
	h.login("u1")
	h.expect(tableLogin, "PlayerLogin|srv|2026-12-18 20:00:00|u1|Nina|1797595200")
	h.advance(10 * time.Second)
	h.disconnect("s1")
	h.advance(time.Second) // Noticed gone at 20:00:11.
	h.advance(59 * time.Second)
	h.expect(tableLogout)
	h.advance(time.Second)
	// The logout carries the time the player left, not the time the window closed.
	h.expect(tableLogout, "PlayerLogout|srv|2026-12-18 20:00:11|u1|Nina|1797595211")
	h.advance(time.Hour)
	h.expect(tableLogout)
}

func TestReconnect(t *testing.T) {
	for _, tc := range []struct {
		name           string
		gone           time.Duration
		logins, logout int
	}{{"within window", 59 * time.Second, 0, 0}, {"after window", 61 * time.Second, 1, 1}} {
		t.Run(tc.name, func(t *testing.T) {
			h := newHarness(t, nil)
			h.connect("s1", "u1")
			h.login("u1")
			h.disconnect("s1")
			h.advance(time.Second)
			h.lines = nil
			h.now = h.now.Add(tc.gone) // No tick: the login itself has to notice the expired window.
			h.connect("s2", "u1")
			h.login("u1")
			logins, logouts := 0, 0
			for _, l := range h.lines {
				if strings.HasPrefix(l, tableLogin+"|") {
					logins++
				} else if strings.HasPrefix(l, tableLogout+"|") {
					logouts++
				}
			}
			if logins != tc.logins || logouts != tc.logout {
				t.Fatalf("got %d logins %d logouts: %q", logins, logouts, h.lines)
			}
			h.lines = nil
			h.advance(time.Hour)
			h.expect(tableLogout) // Still online.
		})
	}
}

func TestReconnectWithoutNewLoginCancelsLogout(t *testing.T) {
	h := newHarness(t, nil)
	h.connect("s1", "u1")
	h.login("u1")
	h.disconnect("s1")
	h.advance(time.Second)
	h.connect("s2", "u1")
	h.advance(30 * time.Second)
	h.advance(time.Hour)
	h.expect(tableLogout)

	// A later departure starts a window of its own instead of continuing the earlier one.
	h.disconnect("s2")
	h.advance(time.Second)
	h.expect(tableLogout)
	h.advance(time.Minute)
	h.expect(tableLogout, "PlayerLogout|srv|2026-12-18 21:00:32|u1|Nina|1797598832")
}

func TestTwoSessionsOfOnePlayer(t *testing.T) {
	h := newHarness(t, nil)
	h.connect("s1", "u1")
	h.login("u1")
	h.connect("s2", "u1")
	h.login("u1")
	if got := h.take(tableLogin); len(got) != 1 {
		t.Fatalf("want one login, got %q", got)
	}
	h.disconnect("s1")
	h.advance(5 * time.Minute)
	if got := h.take(tableOnline); len(got) != 1 || !strings.HasSuffix(got[0], "|1|0|0|1|1|") {
		t.Fatalf("two sessions must count as one player: %q", got)
	}
	h.expect(tableLogout)
	h.disconnect("s2")
	h.advance(time.Second)
	h.advance(time.Minute)
	if got := h.take(tableLogout); len(got) != 1 {
		t.Fatalf("want one logout, got %q", got)
	}
}

// The login event is handled after the player has already left, so no end notification will ever follow it.
func TestLoginHandledAfterSessionEnded(t *testing.T) {
	h := newHarness(t, nil)
	h.login("u1")
	h.advance(time.Second)
	h.advance(time.Minute)
	if got := h.take(tableLogout); len(got) != 1 {
		t.Fatalf("want one logout, got %q", got)
	}
}

func TestOnlineCount(t *testing.T) {
	h := newHarness(t, map[string]string{EnvZoneAreaID: "7|001", EnvChannels: "Guest, Apple"})
	h.advance(59 * time.Second)
	h.expect(tableOnline)
	h.advance(time.Second)
	h.expect(tableOnline, "onlinecnt|2026-12-18 20:01:00||1797595260|||7 001|0|0|0|0|0|")

	h.sessions["s1"] = liveSession{"u1", map[string]string{varChannel: "Guest"}}
	h.sessions["s2"] = liveSession{"u2", map[string]string{varChannel: "Apple"}}
	h.sessions["s3"] = liveSession{"u3", map[string]string{varChannel: "Guest"}} // Never logged in: platform unknown.
	h.login("u1")
	p := loginProps("u2", "Bo")
	p[PropPlatform] = "Android"
	h.event(p)
	h.lines = nil
	h.advance(time.Minute)
	h.expect(tableOnline,
		"onlinecnt|2026-12-18 20:02:00|Apple|1797595320|||7 001|0|1|0|1|1|",
		"onlinecnt|2026-12-18 20:02:00|Guest|1797595320|||7 001|1|0|0|2|2|")
}

func TestRegisterNumPlacement(t *testing.T) {
	for _, tc := range []struct {
		nodes string
		count int64
		want  []string // registernum per line.
	}{
		{"n1", -1, []string{"", ""}}, // Not counted yet: empty, not 0.
		{"n1", 0, []string{"0", ""}},
		{"n1", 42, []string{"42", ""}}, // Once per interval even with several channels.
		{"*", 42, []string{"42", "42"}},
	} {
		h := newHarness(t, map[string]string{EnvRegisterNumNodes: tc.nodes, EnvChannels: "A,B"})
		h.sessions["s1"] = liveSession{"u1", map[string]string{varChannel: "A"}}
		h.sessions["s2"] = liveSession{"u2", map[string]string{varChannel: "B"}}
		h.m.registerNum.Store(tc.count)
		h.advance(time.Minute)
		var got []string
		for _, l := range h.take(tableOnline) {
			got = append(got, l[strings.LastIndex(l, "|")+1:])
		}
		if strings.Join(got, ",") != strings.Join(tc.want, ",") {
			t.Errorf("%s %d: got %q, want %q", tc.nodes, tc.count, got, tc.want)
		}
	}
}

func TestRegisterNumKeepsPreviousValueOnError(t *testing.T) {
	h := newHarness(t, nil)
	var fail error
	h.m.countRegistered = func(ctx context.Context) (int64, error) {
		if _, ok := ctx.Deadline(); !ok {
			t.Error("the count must have a timeout")
		}
		return 7, fail
	}
	fail = errors.New("timeout")
	h.m.refreshRegisterNum(context.Background())
	if n := h.m.registerNum.Load(); n != -1 {
		t.Fatalf("got %d", n)
	}
	fail = nil
	h.m.refreshRegisterNum(context.Background())
	fail = errors.New("timeout")
	h.m.refreshRegisterNum(context.Background())
	if n := h.m.registerNum.Load(); n != 7 {
		t.Fatalf("got %d", n)
	}
}

// Only configured nodes count, and a count that hangs delays neither online lines nor shutdown.
func TestRegisterNumNodeSelectionAndHang(t *testing.T) {
	pc, err := net.ListenPacket("udp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer pc.Close()
	for _, tc := range []struct {
		nodes   string
		counted bool
	}{{"", false}, {"n2", false}, {"n2, n1", true}, {"*", true}} {
		started := make(chan struct{}, 1)
		released := make(chan struct{}, 1)
		m, err := New(Options{Logger: testLogger{}, Node: "n1",
			Env:           map[string]string{EnvUDPAddr: pc.LocalAddr().String(), EnvOnlineInterval: "1", EnvRegisterNumNodes: tc.nodes},
			RangeSessions: func(func(string, map[string]string) bool) {},
			Count:         func(string, map[string]string, int64) {},
			CountRegistered: func(ctx context.Context) (int64, error) {
				started <- struct{}{}
				<-ctx.Done()
				released <- struct{}{}
				return 0, ctx.Err()
			}})
		if err != nil {
			t.Fatal(err)
		}
		buf := make([]byte, 2048)
		_ = pc.SetReadDeadline(time.Now().Add(10 * time.Second))
		n, _, err := pc.ReadFrom(buf)
		if err != nil || !strings.HasSuffix(string(buf[:n]), "|0|0|") {
			t.Fatalf("%q: want an online line without registernum, got %q %v", tc.nodes, buf[:n], err)
		}
		if (len(started) == 1) != tc.counted {
			t.Fatalf("%q: counted=%v, want %v", tc.nodes, len(started) == 1, tc.counted)
		}
		m.Shutdown(context.Background())
		if tc.counted {
			select {
			case <-released:
			case <-time.After(5 * time.Second):
				t.Fatal("shutdown must cancel a running count")
			}
		}
	}
}

func TestOnlineCountAlignedToWallClock(t *testing.T) {
	if got := nextBoundary(testStart.Add(17*time.Second), time.Minute); !got.Equal(testStart.Add(time.Minute)) {
		t.Fatal(got)
	}
}

func TestShutdownFlushesOnlineAndPending(t *testing.T) {
	h := newHarness(t, nil)
	h.connect("s1", "online")
	h.login("online")
	h.connect("s2", "pending")
	h.login("pending")
	h.disconnect("s2")
	h.advance(time.Second)
	h.now = h.now.Add(9 * time.Second)
	h.lines = nil
	h.m.Shutdown(context.Background())
	got := strings.Join(h.take(tableLogout), "\n")
	for _, want := range []string{"PlayerLogout|srv|2026-12-18 20:00:10|online|", "PlayerLogout|srv|2026-12-18 20:00:01|pending|"} {
		if strings.Count(got, want) != 1 {
			t.Fatalf("missing %q in %q", want, got)
		}
	}

	// Sockets stay open until the process exits, so a login can still arrive.
	h.login("late")
	if len(h.lines) != 2 || !strings.HasPrefix(h.lines[0], tableLogin) || !strings.HasPrefix(h.lines[1], tableLogout) {
		t.Fatalf("late login must be paired with a logout: %q", h.lines)
	}
}

func TestShutdownIsBounded(t *testing.T) {
	h := newHarness(t, nil)
	for i := 0; i < 5*burstLines; i++ {
		h.login("u" + strconv.Itoa(i))
	}
	h.lines = nil
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	h.m.Shutdown(ctx)
	if n := len(h.take(tableLogout)); n == 0 || n >= 5*burstLines {
		t.Fatalf("a cancelled shutdown must stop early, sent %d", n)
	}
}

func TestShutdownBurst(t *testing.T) {
	for _, tc := range []struct {
		lines int
		left  time.Duration
		want  int
	}{{0, 5 * time.Second, 20}, {2000, 5 * time.Second, 20}, {8000, 5 * time.Second, 20}, {40000, 5 * time.Second, 100}, {100, 0, 100}} {
		if got := shutdownBurst(tc.lines, tc.left); got != tc.want {
			t.Errorf("%d lines in %s: got %d, want %d", tc.lines, tc.left, got, tc.want)
		}
	}
}

// The server is told to stop while the loop is still pacing out a mass disconnect.
func TestShutdownTakesOverInterruptedLogouts(t *testing.T) {
	h := newHarness(t, nil)
	for i := 0; i < 3*burstLines; i++ {
		h.login("u" + strconv.Itoa(i))
	}
	h.advance(time.Second)
	h.lines = nil
	close(h.m.stopCh)
	h.m.stopOnce.Do(func() {})
	h.advance(time.Minute)
	if n := len(h.lines); n == 0 || n >= 3*burstLines {
		t.Fatalf("the loop must stop early, sent %d", n)
	}
	h.m.Shutdown(context.Background())
	if n := len(h.take(tableLogout)); n != 3*burstLines {
		t.Fatalf("got %d logouts, want %d", n, 3*burstLines)
	}
}

func TestRedialAfterWriteError(t *testing.T) {
	pc, err := net.ListenPacket("udp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer pc.Close()
	h := newHarness(t, map[string]string{EnvUDPAddr: pc.LocalAddr().String()})
	h.m.dial()
	first := h.m.conn
	_ = first.Close() // Every write on it fails from now on.
	if err := h.m.writeUDP([]byte("x")); err == nil {
		t.Fatal("want an error")
	}
	h.m.dial()
	if h.m.conn != first {
		t.Fatal("must wait for the backoff")
	}
	h.now = h.now.Add(redialBackoff)
	h.m.dial()
	if err := h.m.writeUDP([]byte("x")); err != nil || h.m.conn == first {
		t.Fatalf("must have reconnected: %v", err)
	}
}

func TestExternalEventsAreIgnored(t *testing.T) {
	h := newHarness(t, nil)
	h.m.OnEvent(context.Background(), nil, &api.Event{Name: EventName, External: true, Properties: loginProps("u1", "forged")})
	h.m.OnEvent(context.Background(), nil, &api.Event{Name: "other", Properties: loginProps("u1", "x")})
	if len(h.lines) != 0 || len(h.m.players) != 0 {
		t.Fatalf("got %q", h.lines)
	}
}

func TestSeparatorsInsideFields(t *testing.T) {
	h := newHarness(t, nil)
	h.event(loginProps("u1", "a|b")) // Would shift every later column.
	if len(h.lines) != 0 || h.counts[metricRejected+"/"+tableLogin] != 1 {
		t.Fatalf("got %q %v", h.lines, h.counts)
	}
	h.event(loginProps("u1", "a\r\nb"))
	h.expect(tableLogin, "PlayerLogin|srv|2026-12-18 20:00:00|u1|a  b|1797595200")
}

func TestOtherLinesAndBadLogin(t *testing.T) {
	h := newHarness(t, nil)
	h.event(map[string]string{PropLine: "PlayerRegister|x|y"})
	h.expect(tableRegister, "PlayerRegister|x|y")
	h.event(map[string]string{})
	h.event(map[string]string{PropLine: "a|b", PropCols: "x"})
	if len(h.lines) != 0 {
		t.Fatalf("got %q", h.lines)
	}
	for _, key := range []string{PropUserID, PropTimeCol, PropTimekeyCol} {
		p := loginProps("u1", "Nina")
		p[key] = "0"
		if key == PropUserID {
			p[key] = ""
		}
		h.event(p)
		if got := h.take(tableLogin); len(got) != 1 || len(h.m.players) != 0 {
			t.Fatalf("bad %s: login must still be sent, without tracking: %q", key, got)
		}
	}
}

func TestSendErrorsAreCounted(t *testing.T) {
	h := newHarness(t, nil)
	h.writeErr = errors.New("refused")
	h.login("u1")
	h.writeErr = nil
	h.event(map[string]string{PropLine: "PlayerRegister|x"})
	if h.counts[metricSendErrors+"/"+tableLogin] != 1 || h.counts[metricSent+"/"+tableRegister] != 1 || h.counts[metricSent+"/"+tableLogin] != 0 {
		t.Fatalf("got %v", h.counts)
	}
}

func TestUDPEndToEnd(t *testing.T) {
	pc, err := net.ListenPacket("udp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer pc.Close()
	m, err := New(Options{Logger: testLogger{}, Env: map[string]string{EnvUDPAddr: pc.LocalAddr().String()},
		RangeSessions: func(fn func(string, map[string]string) bool) { fn("u1", nil) }, Count: func(string, map[string]string, int64) {}})
	if err != nil {
		t.Fatal(err)
	}
	m.OnEvent(context.Background(), nil, &api.Event{Name: EventName, Properties: loginProps("u1", "Nina")})
	m.Shutdown(context.Background())
	buf := make([]byte, 2048)
	seen := map[string]int{}
	for seen[tableLogin] == 0 || seen[tableLogout] == 0 {
		_ = pc.SetReadDeadline(time.Now().Add(5 * time.Second))
		n, _, err := pc.ReadFrom(buf)
		if err != nil {
			t.Fatalf("seen %v: %v", seen, err)
		}
		seen[strings.SplitN(string(buf[:n]), "|", 2)[0]]++
	}
}

// Random connects, disconnects, logins and ticks. Invariants: logins and logouts strictly alternate per player, the
// online count equals the distinct players with a live session, and shutdown leaves nobody without a logout.
func TestRandomizedInvariants(t *testing.T) {
	for seed := int64(0); seed < 300; seed++ {
		rng := rand.New(rand.NewSource(seed))
		h := newHarness(t, nil)
		open := map[string]bool{}
		nextSession := 0
		check := func() {
			for _, l := range h.lines {
				cols := strings.Split(l, "|")
				switch cols[0] {
				case tableLogin, tableLogout:
					if open[cols[3]] == (cols[0] == tableLogin) {
						t.Fatalf("seed %d: unpaired %q", seed, l)
					}
					open[cols[3]] = cols[0] == tableLogin
				case tableOnline:
					distinct := map[string]bool{}
					for _, s := range h.sessions {
						distinct[s.userID] = true
					}
					if cols[10] != strconv.Itoa(len(distinct)) {
						t.Fatalf("seed %d: online %s, want %d", seed, cols[10], len(distinct))
					}
				}
			}
			h.lines = nil
		}
		for step := 0; step < 400; step++ {
			user := fmt.Sprintf("u%d", rng.Intn(6))
			switch rng.Intn(5) {
			case 0:
				nextSession++
				h.connect(strconv.Itoa(nextSession), user)
				h.login(user)
			case 1:
				h.login(user) // Late, duplicated, or without any session.
			case 2:
				for sid := range h.sessions {
					h.disconnect(sid)
					break
				}
			default:
				h.advance(time.Duration(rng.Intn(40)) * time.Second)
			}
			check()
		}
		h.m.Shutdown(context.Background())
		check()
		for user, stillOpen := range open {
			if stillOpen {
				t.Fatalf("seed %d: %s has no logout", seed, user)
			}
		}
	}
}

func TestConcurrentUse(t *testing.T) {
	h := newHarness(t, nil)
	var wg sync.WaitGroup
	for w := 0; w < 8; w++ {
		wg.Add(1)
		go func(w int) {
			defer wg.Done()
			for i := 0; i < 200; i++ {
				h.login(fmt.Sprintf("u%d", (w*31+i)%50))
			}
		}(w)
	}
	for i := 0; i < 50; i++ {
		h.m.tick(testStart.Add(time.Duration(i) * time.Second))
	}
	h.m.Shutdown(context.Background())
	wg.Wait()
	balance := 0
	for _, l := range h.lines {
		if strings.HasPrefix(l, tableLogin+"|") {
			balance++
		} else if strings.HasPrefix(l, tableLogout+"|") {
			balance--
		}
	}
	if balance != 0 {
		t.Fatalf("%d logins without a logout", balance)
	}
}

// Ticks may overlap the stop signal more than once; each must keep what the previous one could not send.
func TestShutdownKeepsLogoutsOfTwoInterruptedTicks(t *testing.T) {
	h := newHarness(t, nil)
	for i := 0; i < 3*burstLines; i++ {
		h.login("a" + strconv.Itoa(i))
	}
	h.advance(time.Second)
	for i := 0; i < 3*burstLines; i++ {
		h.login("b" + strconv.Itoa(i))
	}
	h.advance(time.Second)
	h.lines = nil
	close(h.m.stopCh)
	h.m.stopOnce.Do(func() {})
	h.advance(59 * time.Second) // The window of the first group closes.
	h.advance(time.Second)      // The window of the second group closes.
	h.m.Shutdown(context.Background())
	seen := map[string]int{}
	for _, l := range h.take(tableLogout) {
		seen[strings.Split(l, "|")[3]]++
	}
	if len(seen) != 6*burstLines {
		t.Fatalf("got logouts of %d players, want %d", len(seen), 6*burstLines)
	}
	for user, n := range seen {
		if n != 1 {
			t.Fatalf("%s has %d logouts", user, n)
		}
	}
}

// Session variables are chosen by the client, so they must not be able to add lines or put text into them.
func TestChannelsOutsideTheAllowListAreMerged(t *testing.T) {
	for _, tc := range []struct{ allowed, want string }{
		{"Guest,Apple", "=1,Apple=1,Guest=2,other=3000"},
		{"", "=3004"}, // Nothing is known about any channel, so none is claimed.
	} {
		h := newHarness(t, map[string]string{EnvChannels: tc.allowed})
		add := func(user, channel string) {
			id := strconv.Itoa(len(h.sessions))
			h.sessions[id] = liveSession{user, map[string]string{varChannel: channel}}
		}
		for i := 0; i < 3000; i++ {
			add(fmt.Sprintf("x%d", i), fmt.Sprintf("%d%s", i, strings.Repeat("A", 100)))
		}
		add("none", "")
		add("apple", "Apple")
		add("guest", "Guest")
		// Two sessions of one player: the known channel wins over an unknown or a missing one.
		add("two", "Aaa")
		add("two", "Guest")
		add("two", "")
		h.advance(time.Minute)
		var got []string
		for _, l := range h.take(tableOnline) {
			cols := strings.Split(l, "|")
			got = append(got, cols[2]+"="+cols[10])
		}
		if strings.Join(got, ",") != tc.want {
			t.Errorf("%q: got %d lines %.200q, want %s", tc.allowed, len(got), got, tc.want)
		}
	}
}

// A receiver groups the lines of all nodes by time, so the time is the planned one, not that of the tick.
func TestOnlineLineCarriesPlannedTime(t *testing.T) {
	h := newHarness(t, nil)
	line := func(at, timekey string) string { return "onlinecnt|" + at + "||" + timekey + "||||0|0|0|0|0|" }
	h.advance(58 * time.Second)
	h.advance(5 * time.Second)
	h.expect(tableOnline, line("2026-12-18 20:01:00", "1797595260"))
	// Minutes missed by a stalled loop are skipped, not made up with a count that was never taken.
	h.advance(3*time.Minute + 10*time.Second)
	h.expect(tableOnline, line("2026-12-18 20:04:00", "1797595440"))
	h.advance(46 * time.Second)
	h.expect(tableOnline)
	h.advance(time.Second)
	h.expect(tableOnline, line("2026-12-18 20:05:00", "1797595500"))
}

func TestOnlineLinesStopOnShutdown(t *testing.T) {
	var channels []string
	for i := 0; i < 5*burstLines; i++ {
		channels = append(channels, "c"+strconv.Itoa(i))
	}
	h := newHarness(t, map[string]string{EnvChannels: strings.Join(channels, ",")})
	for _, c := range channels {
		h.sessions[c] = liveSession{"u" + c, map[string]string{varChannel: c}}
	}
	close(h.m.stopCh)
	h.advance(time.Minute)
	if n := len(h.take(tableOnline)); n == 0 || n >= len(channels) {
		t.Fatalf("must stop early, sent %d", n)
	}
}

func TestSendFailuresAreLoggedOncePerMinute(t *testing.T) {
	h := newHarness(t, nil)
	log := &recordingLogger{}
	h.m.logger = log
	fail := func(n int) {
		h.writeErr = errors.New("refused")
		for i := 0; i < n; i++ {
			h.event(map[string]string{PropLine: "PlayerRegister|x"})
		}
		h.writeErr = nil
	}
	expect := func(want ...string) {
		t.Helper()
		if len(log.warn) != len(want) {
			t.Fatalf("got %d warnings %.300q, want %d", len(log.warn), log.warn, len(want))
		}
		for i, w := range want {
			if !strings.Contains(log.warn[i], w) {
				t.Fatalf("got %q, want it to contain %q", log.warn[i], w)
			}
		}
		log.warn = nil
	}
	fail(500)
	expect(" 1 line")
	h.advance(59 * time.Second)
	expect()
	h.advance(time.Second) // The rest is reported even though nothing fails any more.
	expect(" 499 line")
	h.advance(time.Hour)
	expect()
	fail(1)
	expect(" 1 line")
	fail(7)
	h.m.Shutdown(context.Background())
	expect(" 7 line")
	if n := h.counts[metricSendErrors+"/"+tableRegister]; n != 508 {
		t.Fatalf("every failure must be counted, got %d", n)
	}
}

func TestSessionsWithoutUserAreNotCounted(t *testing.T) {
	h := newHarness(t, nil)
	h.connect("s1", "")
	h.connect("s2", "00000000-0000-0000-0000-000000000000")
	h.connect("s3", "u1")
	h.advance(time.Minute)
	if got := h.take(tableOnline); len(got) != 1 || !strings.HasSuffix(got[0], "|1|1|") {
		t.Fatalf("got %q", got)
	}
}

func TestStartupLogTellsWhoReportsRegisterNum(t *testing.T) {
	for nodes, want := range map[string]string{"": "registernum off", "n2": "registernum off", "n1,n2": "registernum on one line", "*": "registernum on every line"} {
		log := &recordingLogger{}
		m, err := New(Options{Logger: log, Node: "n1", Env: map[string]string{EnvUDPAddr: "127.0.0.1:9", EnvRegisterNumNodes: nodes},
			RangeSessions:   func(func(string, map[string]string) bool) {},
			Count:           func(string, map[string]string, int64) {},
			CountRegistered: func(context.Context) (int64, error) { return 1, nil }})
		if err != nil {
			t.Fatal(err)
		}
		if len(log.info) != 1 || !strings.Contains(log.info[0], want) {
			t.Errorf("%q: got %q, want it to contain %q", nodes, log.info, want)
		}
		m.Shutdown(context.Background())
	}
}

// A refused port is reported by the write that follows the lost line, and that write sends nothing itself.
func TestLineIsResentAfterRefusal(t *testing.T) {
	pc, err := net.ListenPacket("udp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr := pc.LocalAddr().String()
	_ = pc.Close()
	h := newHarness(t, map[string]string{EnvUDPAddr: addr})
	h.m.write = h.m.writeUDP
	h.m.dial()
	h.event(map[string]string{PropLine: "PlayerRegister|lost"})
	time.Sleep(100 * time.Millisecond) // For the refusal to arrive.
	if pc, err = net.ListenPacket("udp", addr); err != nil {
		t.Fatal(err)
	}
	defer pc.Close()
	h.event(map[string]string{PropLine: "PlayerRegister|first"})
	buf := make([]byte, 100)
	_ = pc.SetReadDeadline(time.Now().Add(2 * time.Second))
	n, _, err := pc.ReadFrom(buf)
	if err != nil || string(buf[:n]) != "PlayerRegister|first" {
		t.Fatalf("got %q %v", buf[:n], err)
	}
	// Both lines were handed to the network, and one of them is known to be lost.
	if h.counts[metricSent+"/"+tableRegister] != 2 || h.counts[metricSendErrors+"/unknown"] != 1 || h.counts[metricSendErrors+"/"+tableRegister] != 0 {
		t.Fatalf("got %v", h.counts)
	}
}
