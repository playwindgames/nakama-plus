// Package flowlog sends pipe-separated player activity lines to an external log server over UDP.
//
// Responsibilities are split with the game's runtime code:
//
//   - Runtime code (JS) owns the columns. It builds complete register and login lines and hands them over with
//     nk.event("flowlog", {...}), see the Prop constants.
//   - This module does what runtime code cannot: send UDP, send a logout line once a player is gone, and send the
//     number of online players at a fixed interval.
//
// Who is online is always read from the live session registry. Session start/end events are deliberately not used:
// they are handled by several workers without ordering, and are dropped when the event queue is full, so counters or
// logouts derived from them would drift.
package flowlog

import (
	"context"
	"errors"
	"net"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/doublemo/nakama-common/api"
	"github.com/doublemo/nakama-common/runtime"
)

// EventName is the name of the custom event that carries a line.
const EventName = "flowlog"

// Properties of the custom event.
const (
	PropLine       = "line"        // Required. The complete line; the first column is the table name.
	PropCols       = "cols"        // Optional. Expected column count; a line that does not match is rejected.
	PropUserID     = "user_id"     // PlayerLogin only. The Nakama user ID.
	PropTimeCol    = "time_col"    // PlayerLogin only. 0-based index of dtEventTime, rewritten for the logout line.
	PropTimekeyCol = "timekey_col" // PlayerLogin only. 0-based index of timekey, rewritten for the logout line.
	PropPlatform   = "platform"    // PlayerLogin only, optional: ios, android or pc.
)

const (
	tableRegister = "PlayerRegister"
	tableLogin    = "PlayerLogin"
	tableLogout   = "PlayerLogout"
	tableOnline   = "onlinecnt"

	// varChannel is the session variable the client sets on authentication to report its login channel.
	varChannel = "channel"
	// otherChannel stands for every channel that is not configured.
	otherChannel = "other"

	// noUserID is how the server formats a missing user ID.
	noUserID = "00000000-0000-0000-0000-000000000000"

	timeLayout = "2006-01-02 15:04:05"

	metricSent       = "flowlog_lines_sent"
	metricSendErrors = "flowlog_send_errors"
	metricRejected   = "flowlog_lines_rejected"
	metricSuppressed = "flowlog_logins_suppressed"

	pollInterval  = time.Second
	dialTimeout   = 2 * time.Second
	redialBackoff = 30 * time.Second

	// Lines are paced at 2000 per second, because UDP has no back pressure: a default Linux receive buffer holds only a
	// few hundred lines, and whatever a mass disconnect or a shutdown sends beyond that is lost without an error.
	burstLines = 20
	burstPause = 10 * time.Millisecond

	countTimeout = 30 * time.Second

	failureLogInterval = time.Minute
)

var errNotConnected = errors.New("log server address is not resolved")

// Options are the server facilities the module depends on.
type Options struct {
	Logger runtime.Logger
	Env    map[string]string
	// Node is the name of this server.
	Node string
	// RangeSessions calls fn for every live session on this node until fn returns false.
	RangeSessions func(fn func(userID string, vars map[string]string) bool)
	// Count adds delta to a custom metrics counter.
	Count func(name string, tags map[string]string, delta int64)
	// CountRegistered returns the number of players who finished creating a character. It may scan a large table.
	CountRegistered func(ctx context.Context) (int64, error)
}

// player is someone whose login line was sent and whose logout line is still owed.
type player struct {
	cols        []string
	timeCol     int
	timekeyCol  int
	platform    string
	absentSince time.Time // Zero while the player has a live session.
}

type Module struct {
	logger        runtime.Logger
	config        *config
	rangeSessions func(fn func(userID string, vars map[string]string) bool)
	count         func(name string, tags map[string]string, delta int64)
	now           func() time.Time

	countRegistered func(ctx context.Context) (int64, error)
	registerNum     atomic.Int64 // Negative until the first count succeeds.

	// write sends one datagram. Replaced in tests.
	write func(payload []byte) error

	mu      sync.Mutex
	players map[string]*player // By user ID.
	closed  bool               // Set on shutdown: nothing will observe later logins, so their logout is sent right away.

	nextOnline time.Time // Only used by the loop.
	backlog    []string  // Logout lines the loop had no time to send. Only used by the loop, then by Shutdown.

	connMu   sync.Mutex
	conn     net.Conn
	stale    bool // The last write failed, the address may have moved.
	nextDial time.Time

	failMu      sync.Mutex
	failures    int // Not logged yet.
	lastFailure error
	nextFailLog time.Time

	stopOnce sync.Once
	stopCh   chan struct{}
	doneCh   chan struct{}
}

// New validates the configuration and starts the module. It returns nil without an error if no address is configured.
func New(opts Options) (*Module, error) {
	c, err := parseConfig(opts.Env)
	if err != nil {
		return nil, err
	}
	if c == nil {
		opts.Logger.Info("flowlog disabled: %s is empty", EnvUDPAddr)
		return nil, nil
	}
	m := newModule(c, opts)
	m.write = m.writeUDP
	// A log server that cannot be resolved must not keep the game server from starting; the loop keeps retrying.
	m.dial()
	go m.loop()
	registerNum := "off"
	if c.registerNumEveryLine || c.registerNumNodes[opts.Node] {
		go m.registerNumLoop()
		registerNum = "on one line per interval"
		if c.registerNumEveryLine {
			registerNum = "on every line"
		}
	}
	opts.Logger.Info("flowlog enabled: udp %s, online interval %s, reconnect window %s, timezone %s, %d channels, node %s: registernum %s",
		c.addr, c.onlineInterval, c.reconnectWindow, c.location, len(c.channels), opts.Node, registerNum)
	return m, nil
}

func newModule(c *config, opts Options) *Module {
	m := &Module{
		logger:        opts.Logger,
		config:        c,
		rangeSessions: opts.RangeSessions,
		count:         opts.Count,
		now:           time.Now,
		players:       make(map[string]*player),
		stopCh:        make(chan struct{}),
		doneCh:        make(chan struct{}),

		countRegistered: opts.CountRegistered,
	}
	m.registerNum.Store(-1)
	m.nextOnline = nextBoundary(m.now(), c.onlineInterval)
	return m
}

// OnEvent handles custom events. Register it as a Go runtime event function.
func (m *Module) OnEvent(_ context.Context, _ runtime.Logger, evt *api.Event) {
	// Clients can submit events of any name through the public API; those are marked external and must not be able to
	// forge lines.
	if evt.GetName() != EventName || evt.GetExternal() {
		return
	}

	props := evt.GetProperties()
	line := sanitizeLine(props[PropLine])
	cols := strings.Split(line, "|")
	table := cols[0]
	if table == "" {
		m.reject(table, "empty_table", "line has no table name")
		return
	}
	if raw := props[PropCols]; raw != "" {
		if want, err := strconv.Atoi(raw); err != nil || want != len(cols) {
			// Usually an unescaped separator inside a field. Sending it would shift every later column.
			m.reject(table, "column_count", "line has "+strconv.Itoa(len(cols))+" columns, expected "+raw)
			return
		}
	}

	if table != tableLogin {
		m.send(table, line)
		return
	}
	m.onLogin(line, cols, props)
}

func (m *Module) onLogin(line string, cols []string, props map[string]string) {
	userID := props[PropUserID]
	timeCol, timeErr := strconv.Atoi(props[PropTimeCol])
	timekeyCol, timekeyErr := strconv.Atoi(props[PropTimekeyCol])
	if userID == "" || timeErr != nil || timekeyErr != nil || timeCol < 1 || timeCol >= len(cols) || timekeyCol < 1 || timekeyCol >= len(cols) {
		// The login itself is valid data, but no logout can be derived from it.
		m.count(metricRejected, map[string]string{"table": tableLogout, "reason": "bad_login_props"}, 1)
		m.logger.Warn("flowlog: login line without a usable %s, %s or %s, its logout will be missing", PropUserID, PropTimeCol, PropTimekeyCol)
		m.send(tableLogin, line)
		return
	}

	next := &player{cols: cols, timeCol: timeCol, timekeyCol: timekeyCol, platform: strings.ToLower(props[PropPlatform])}
	now := m.now()

	m.mu.Lock()
	prev := m.players[userID]
	if prev != nil && !m.expired(prev, now) {
		// A reconnect within the window, or a second session of the same player: one login and one logout in total.
		m.players[userID] = next
		m.mu.Unlock()
		m.count(metricSuppressed, nil, 1)
		return
	}
	closed := m.closed
	if closed {
		delete(m.players, userID)
	} else {
		m.players[userID] = next
	}
	m.mu.Unlock()

	if prev != nil {
		m.send(tableLogout, m.logoutLine(prev, prev.absentSince))
	}
	m.send(tableLogin, line)
	if closed {
		m.send(tableLogout, m.logoutLine(next, now))
	}
}

func (m *Module) expired(p *player, now time.Time) bool {
	return !p.absentSince.IsZero() && now.Sub(p.absentSince) >= m.config.reconnectWindow
}

func (m *Module) logoutLine(p *player, at time.Time) string {
	cols := append([]string(nil), p.cols...)
	cols[0] = tableLogout
	cols[p.timeCol] = at.In(m.config.location).Format(timeLayout)
	cols[p.timekeyCol] = strconv.FormatInt(at.Unix(), 10)
	return strings.Join(cols, "|")
}

func (m *Module) loop() {
	defer close(m.doneCh)
	ticker := time.NewTicker(pollInterval)
	defer ticker.Stop()
	for {
		select {
		case <-m.stopCh:
			return
		case <-ticker.C:
			// Both can be ready after a long tick, and select picks either.
			select {
			case <-m.stopCh:
				return
			default:
			}
			m.safeTick()
		}
	}
}

// registerNumLoop counts in its own goroutine, so a slow count never delays an online count line.
func (m *Module) registerNumLoop() {
	ctx, cancelFn := context.WithCancel(context.Background())
	defer cancelFn()
	go func() {
		select {
		case <-m.stopCh:
			cancelFn()
		case <-ctx.Done():
		}
	}()
	ticker := time.NewTicker(m.config.registerNumInterval)
	defer ticker.Stop()
	for {
		m.refreshRegisterNum(ctx)
		select {
		case <-m.stopCh:
			return
		case <-ticker.C:
		}
	}
}

func (m *Module) refreshRegisterNum(ctx context.Context) {
	countCtx, cancelFn := context.WithTimeout(ctx, countTimeout)
	defer cancelFn()
	start := time.Now()
	n, err := m.countRegistered(countCtx)
	if err != nil {
		if ctx.Err() == nil {
			m.logger.Warn("flowlog: counting registered players failed after %s, keeping the previous value: %v", time.Since(start), err)
		}
		return
	}
	m.registerNum.Store(n)
	m.logger.Debug("flowlog: counted %d registered players in %s", n, time.Since(start))
}

// safeTick keeps a bug in this module from taking the game server down.
func (m *Module) safeTick() {
	defer func() {
		if r := recover(); r != nil {
			m.logger.Error("flowlog: recovered from panic: %v", r)
		}
	}()
	m.dial()
	m.tick(m.now())
}

// tick compares the players owed a logout with the live sessions, and sends the online count when it is due.
func (m *Module) tick(now time.Time) {
	m.logFailures(false)
	online := m.onlinePlayers()

	var logouts []string
	platforms := make(map[string]string, len(online))
	m.mu.Lock()
	for userID, p := range m.players {
		if _, ok := online[userID]; ok {
			p.absentSince = time.Time{}
			platforms[userID] = p.platform
			continue
		}
		if p.absentSince.IsZero() {
			p.absentSince = now
		}
		if m.expired(p, now) {
			logouts = append(logouts, m.logoutLine(p, p.absentSince))
			delete(m.players, userID)
		}
	}
	m.mu.Unlock()

	if sent := m.sendPaced(tableLogout, logouts, burstLines, m.stopCh); sent < len(logouts) {
		m.backlog = append(m.backlog, logouts[sent:]...)
		return
	}

	if !now.Before(m.nextOnline) {
		// Nodes tick at different moments of a second. Lines carry the planned time, so a receiver can group by it.
		m.sendPaced(tableOnline, m.onlineLines(online, platforms, now.Truncate(m.config.onlineInterval)), burstLines, m.stopCh)
		m.nextOnline = nextBoundary(now, m.config.onlineInterval)
	}
}

// onlinePlayers returns the login channel of every player with a live session on this node.
func (m *Module) onlinePlayers() map[string]string {
	online := make(map[string]string)
	m.rangeSessions(func(userID string, vars map[string]string) bool {
		if userID == "" || userID == noUserID {
			return true
		}
		channel := m.channel(vars[varChannel])
		if seen, ok := online[userID]; !ok || preferChannel(channel, seen) {
			online[userID] = channel
		}
		return true
	})
	return online
}

// channel maps what a client reported to one of the configured channels.
func (m *Module) channel(reported string) string {
	switch {
	case reported == "" || len(m.config.channels) == 0:
		return ""
	case m.config.channels[reported]:
		return reported
	}
	return otherChannel
}

// preferChannel makes the channel of a player with several sessions independent of their order: a configured channel
// wins over another one, which wins over none.
func preferChannel(channel, over string) bool {
	rank := func(c string) int {
		switch c {
		case "":
			return 2
		case otherChannel:
			return 1
		}
		return 0
	}
	if a, b := rank(channel), rank(over); a != b {
		return a < b
	}
	return channel < over
}

// onlineLines builds one line per login channel, or a single zero line so that a silent node can be told apart from an
// empty one. Columns:
//
//	onlinecnt|dtEventTime|login_channel|timekey|country|countryID|zoneareaid|ios|android|pc|all|onlinecnt|registernum
//
// country and countryID need an IP database and are empty. registernum is empty unless this node is configured to fill
// it and has counted at least once; it is never reported as 0 for lack of a value.
func (m *Module) onlineLines(online, platforms map[string]string, now time.Time) []string {
	type counts struct{ ios, android, pc, all int }
	byChannel := make(map[string]*counts)
	for userID, channel := range online {
		c := byChannel[channel]
		if c == nil {
			c = &counts{}
			byChannel[channel] = c
		}
		c.all++
		switch platforms[userID] {
		case "ios":
			c.ios++
		case "android":
			c.android++
		case "pc":
			c.pc++
		}
	}
	if len(byChannel) == 0 {
		byChannel[""] = &counts{}
	}
	channels := make([]string, 0, len(byChannel))
	for channel := range byChannel {
		channels = append(channels, channel)
	}
	sort.Strings(channels)

	lines := make([]string, 0, len(channels))
	for i, channel := range channels {
		c := byChannel[channel]
		registerNum := ""
		if n := m.registerNum.Load(); n >= 0 && (i == 0 || m.config.registerNumEveryLine) {
			registerNum = strconv.FormatInt(n, 10)
		}
		lines = append(lines, strings.Join([]string{
			tableOnline, now.In(m.config.location).Format(timeLayout), channel, strconv.FormatInt(now.Unix(), 10),
			"", "", m.config.zoneAreaID,
			strconv.Itoa(c.ios), strconv.Itoa(c.android), strconv.Itoa(c.pc), strconv.Itoa(c.all), strconv.Itoa(c.all), registerNum,
		}, "|"))
	}
	return lines
}

// ShutdownTimeout is the longest Shutdown should be allowed to take.
func (m *Module) ShutdownTimeout() time.Duration {
	return m.config.shutdownTimeout
}

// Shutdown sends the logout line of every player still known to this node. The server does not close client sessions
// before it exits, so this covers players who are online as well as those inside their reconnect window.
func (m *Module) Shutdown(ctx context.Context) {
	m.stopOnce.Do(func() { close(m.stopCh) })
	defer m.logFailures(true)
	select {
	case <-m.doneCh:
	case <-ctx.Done():
	}

	var lines []string
	select {
	case <-m.doneCh:
		lines = m.backlog
	default: // The loop is still running and owns the backlog.
	}

	now := m.now()
	m.mu.Lock()
	m.closed = true
	for _, p := range m.players {
		at := p.absentSince
		if at.IsZero() {
			at = now
		}
		lines = append(lines, m.logoutLine(p, at))
	}
	m.players = make(map[string]*player)
	m.mu.Unlock()

	burst := burstLines
	if deadline, ok := ctx.Deadline(); ok {
		burst = shutdownBurst(len(lines), time.Until(deadline))
	}
	if handled := m.sendPaced(tableLogout, lines, burst, ctx.Done()); handled < len(lines) {
		m.logger.Warn("flowlog shutdown timed out: %d of %d logout lines were not sent", len(lines)-handled, len(lines))
		return
	}
	m.logger.Info("flowlog shutdown: flushed %d logout lines", len(lines))
}

// shutdownBurst keeps the normal pace if all lines fit into the time left, and only then goes as fast as it has to.
func shutdownBurst(lines int, left time.Duration) int {
	// A fifth of the time is kept as a margin for pauses that take longer than requested.
	bursts := int(left * 4 / 5 / burstPause)
	if bursts < 1 {
		bursts = 1
	}
	return max(burstLines, (lines+bursts-1)/bursts)
}

// sendPaced returns how many lines were handled before cancel fired.
func (m *Module) sendPaced(table string, lines []string, burst int, cancel <-chan struct{}) int {
	for i, line := range lines {
		if i > 0 && i%burst == 0 {
			select {
			case <-cancel:
				return i
			case <-time.After(burstPause):
			}
		}
		m.send(table, line)
	}
	return len(lines)
}

func (m *Module) send(table, line string) {
	err := m.write([]byte(line))
	if errors.Is(err, syscall.ECONNREFUSED) {
		// This is about an earlier line, already counted as sent; the current one has not left yet. The table of the lost
		// line is not known.
		m.sendFailed("unknown", err)
		err = m.write([]byte(line))
	}
	if err != nil {
		m.sendFailed(metricTable(table), err)
		return
	}
	m.count(metricSent, map[string]string{"table": metricTable(table)}, 1)
}

func (m *Module) sendFailed(table string, err error) {
	m.count(metricSendErrors, map[string]string{"table": table}, 1)
	m.failMu.Lock()
	m.failures++
	m.lastFailure = err
	m.failMu.Unlock()
	m.logFailures(false)
}

// logFailures sums up failed lines in at most one warning per interval, because an unreachable log server fails every
// line. The loop calls it as well, so the last failures of a series are not left out.
func (m *Module) logFailures(force bool) {
	now := m.now()
	m.failMu.Lock()
	n, err := m.failures, m.lastFailure
	if n == 0 || (!force && now.Before(m.nextFailLog)) {
		m.failMu.Unlock()
		return
	}
	m.failures = 0
	m.nextFailLog = now.Add(failureLogInterval)
	m.failMu.Unlock()
	m.logger.Warn("flowlog: %d line(s) lost since the last warning of this kind, most recent error: %v", n, err)
}

func (m *Module) reject(table, reason, detail string) {
	m.count(metricRejected, map[string]string{"table": metricTable(table), "reason": reason}, 1)
	m.logger.Warn("flowlog: rejected a %s line: %s", metricTable(table), detail)
}

// metricTable bounds the number of distinct metric labels.
func metricTable(table string) string {
	switch table {
	case tableRegister, tableLogin, tableLogout, tableOnline:
		return table
	}
	return "other"
}

func (m *Module) dial() {
	m.connMu.Lock()
	needed := (m.conn == nil || m.stale) && !m.now().Before(m.nextDial)
	if needed {
		m.nextDial = m.now().Add(redialBackoff)
	}
	m.connMu.Unlock()
	if !needed {
		return
	}
	conn, err := net.DialTimeout("udp", m.config.addr, dialTimeout)
	if err != nil {
		m.logger.Warn("flowlog: cannot resolve log server %s, retrying in %s: %v", m.config.addr, redialBackoff, err)
		return
	}
	m.connMu.Lock()
	old := m.conn
	m.conn, m.stale = conn, false
	m.connMu.Unlock()
	if old != nil {
		_ = old.Close()
	}
}

func (m *Module) writeUDP(payload []byte) error {
	m.connMu.Lock()
	conn := m.conn
	m.connMu.Unlock()
	if conn == nil {
		return errNotConnected
	}
	_, err := conn.Write(payload)
	if err != nil {
		// Keep using the connection, a refused port may come back, but let the loop resolve the address again.
		m.connMu.Lock()
		m.stale = true
		m.connMu.Unlock()
	}
	return err
}

// nextBoundary aligns online counts to the wall clock.
func nextBoundary(now time.Time, interval time.Duration) time.Time {
	return now.Truncate(interval).Add(interval)
}

var lineReplacer = strings.NewReplacer("\r", " ", "\n", " ", "\x00", " ")

func sanitizeLine(s string) string {
	return lineReplacer.Replace(s)
}

func sanitizeField(s string) string {
	return strings.ReplaceAll(sanitizeLine(s), "|", " ")
}
