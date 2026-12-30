// Package shushu reports logouts and the number of online players to the ThinkingData ("shushu") analytics service.
//
// The runtime code (JS) keeps one storage row per player who is online, written in the same transaction as the login.
// This module does what runtime code cannot, because it has no timers:
//
//   - every 10 seconds it ends the sessions of players who are gone, storing a logout event in the same statement;
//   - every minute it stores how many sessions are left;
//   - it sends stored events over HTTP and deletes them once the receiver has accepted them.
//
// One node at a time does this, elected through a lease in the database. The lease only saves work: if two nodes
// overlap, storage versions keep a session from ending twice, and repeated events carry the same #uuid.
package shushu

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"sync"
	"sync/atomic"
	"time"

	"github.com/doublemo/nakama-common/runtime"
	"github.com/gofrs/uuid/v5"
	"github.com/jackc/pgx/v5"
)

const (
	sweepInterval = 10 * time.Second
	sweepBudget   = 8 * time.Second // One pass must not run into the next; whatever is left is picked up there.
	maxSweepFails = 3

	// A count taken later than this belongs to another moment. The minute is left out instead.
	countWindow = 15 * time.Second
	// The receiver recognises repeated events for a few hours only, and an old count is of no use to anybody.
	countMaxAge = time.Hour

	// No maintenance takes this long, so reporting was switched off. What is left from before is discarded instead of
	// being reported days or weeks late. After a shorter break everything is still reported.
	discardGap   = 24 * time.Hour
	discardBatch = 5000

	sendInterval = time.Second
	sendTimeout  = 5 * time.Second
	sendBatch    = 50
	minBackoff   = time.Second
	maxBackoff   = 5 * time.Minute

	backlogWarnAge  = 10 * time.Minute
	backlogCountMax = 10000 // Counting stops here: a larger backlog is reported as this many.
	warnInterval    = 5 * time.Minute
	shutdownTimeout = time.Second // For stopping, and again for the lease. The exit margin of deployments has no room for more.

	metricLeader     = "shushu_leader"
	metricPending    = "shushu_pending_events"
	metricOldest     = "shushu_oldest_event_sec"
	metricCountAge   = "shushu_ccu_age_sec"
	metricSent       = "shushu_events_sent"
	metricSendErrors = "shushu_send_errors"
	metricFailures   = "shushu_send_failures_in_a_row"
	metricRejected   = "shushu_events_rejected"
	metricDropped    = "shushu_ccu_dropped"
	metricLogouts    = "shushu_logouts"
)

// Options are the server facilities the module depends on.
type Options struct {
	Logger runtime.Logger
	// Env is the runtime environment. New sets EnvReady in it, so it must run before the runtime code reads it.
	Env map[string]string
	// Node is the name of this server.
	Node string
	DB   pgx.ConnConfig
	// Count adds delta to a custom metrics counter, Gauge sets a custom metrics gauge.
	Count func(name string, tags map[string]string, delta int64)
	Gauge func(name string, tags map[string]string, value float64)
}

type Module struct {
	logger runtime.Logger
	config *config
	count  func(name string, tags map[string]string, delta int64)
	gauge  func(name string, tags map[string]string, value float64)
	now    func() time.Time
	db     *sql.DB
	store  *store
	client *http.Client

	leaderUntil atomic.Pointer[time.Time]
	// Set once this node, since it became the leader, knows that no events are left which must not be sent any more.
	clean atomic.Bool

	// Only used by the sweep loop.
	gapFrom       int64
	discardBudget time.Duration
	discardedGap  int64
	lastCount     time.Time
	nextWarn      time.Time

	// Only used by the send loop.
	nextSend time.Time
	backoff  time.Duration
	failures int // In a row.

	ctx      context.Context
	cancelFn context.CancelFunc
	wg       sync.WaitGroup
}

// New validates the configuration and starts the module. It returns nil without an error if the module is disabled.
func New(opts Options) (*Module, error) {
	delete(opts.Env, EnvReady)
	c, err := parseConfig(opts.Env)
	if err != nil {
		return nil, err
	}
	if c == nil {
		opts.Logger.Info("shushu disabled: %s is not true", EnvEnabled)
		return nil, nil
	}
	m := newModule(c, opts)
	// Deal with rows from an earlier time first. The runtime code would otherwise continue sessions that nobody kept up
	// to date while reporting was off.
	m.safely(func() { m.takeOver() })
	opts.Env[EnvReady] = c.ready()
	m.wg.Add(2)
	go m.sweepLoop()
	go m.sendLoop()
	opts.Logger.Info("shushu enabled: region %s, logout after %s in the background or %s of silence, events %s and %s, node %s",
		c.region, c.logoutAfter, c.silentAfter, c.logoutEvent, c.ccuEvent, opts.Node)
	return m, nil
}

func newModule(c *config, opts Options) *Module {
	db := openDB(opts.DB)
	m := &Module{
		logger: opts.Logger, config: c, count: opts.Count, gauge: opts.Gauge, now: time.Now, db: db,
		// A restarted node must not mistake the lease of its previous life for its own.
		store: &store{db: db, owner: opts.Node + "/" + uuid.Must(uuid.NewV4()).String()},
		client: &http.Client{
			Timeout: sendTimeout,
			// The configured header can be a credential, and would be sent along to wherever the redirect points.
			CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
		},
	}
	m.ctx, m.cancelFn = context.WithCancel(context.Background())
	m.lastCount = m.now()
	m.discardBudget = sweepBudget
	return m
}

// Shutdown stops the module and hands the lease over, so another node continues right away.
func (m *Module) Shutdown() {
	m.cancelFn()
	done := make(chan struct{})
	go func() { m.wg.Wait(); close(done) }()
	select {
	case <-done:
	case <-time.After(shutdownTimeout):
	}
	m.releaseLease()
	_ = m.db.Close()
}

func (m *Module) sweepLoop() {
	defer m.wg.Done()
	for {
		m.safely(m.sweep)
		// Aligned to the wall clock, so that a sweep falls on every full minute.
		next := m.now().Truncate(sweepInterval).Add(sweepInterval)
		select {
		case <-m.ctx.Done():
			return
		case <-time.After(next.Sub(m.now())):
		}
	}
}

func (m *Module) sendLoop() {
	defer m.wg.Done()
	ticker := time.NewTicker(sendInterval)
	defer ticker.Stop()
	for {
		select {
		case <-m.ctx.Done():
			return
		case <-ticker.C:
			m.safely(m.sendPending)
		}
	}
}

// safely keeps a bug in this module from taking the game server down.
func (m *Module) safely(fn func()) {
	defer func() {
		if r := recover(); r != nil {
			m.logger.Error("shushu: recovered from panic: %v", r)
		}
	}()
	fn()
}

func (m *Module) leading() bool {
	until := m.leaderUntil.Load()
	return until != nil && time.Now().Before(*until)
}

func (m *Module) renewLease() {
	start := time.Now()
	held, gapFrom, err := m.store.acquireLease(m.ctx)
	if err != nil {
		// Keep going until the lease runs out, if there is one: nobody else can take it before.
		m.warn("cannot renew the lease", err)
		return
	}
	if !held {
		m.leaderUntil.Store(nil)
		return
	}
	if !m.leading() {
		m.clean.Store(false)
		m.lastCount = m.now()
		m.logger.Info("shushu: this node now reports sessions")
	}
	until := start.Add(leaseDuration)
	m.leaderUntil.Store(&until)
	m.gapFrom = gapFrom
}

func (m *Module) releaseLease() {
	m.leaderUntil.Store(nil)
	ctx, cancelFn := context.WithTimeout(context.Background(), shutdownTimeout)
	defer cancelFn()
	if err := m.store.releaseLease(ctx); err != nil {
		m.logger.Warn("shushu: cannot release the lease, another node takes over within %s: %v", leaseDuration, err)
	}
}

// takeOver renews the lease and, on the node that holds it, ends the sessions of players who are gone. It returns how
// many are online, and false if this node does not lead or could not tell.
func (m *Module) takeOver() (online int, ok bool) {
	m.renewLease()
	if !m.leading() {
		return 0, false
	}
	if m.gapFrom > 0 && m.gapFrom != m.discardedGap && !m.discardOld() {
		return 0, false
	}
	m.clean.Store(true)

	start, now := time.Now(), m.now()
	sessions, err := m.store.sessions(m.ctx)
	if err != nil {
		m.warn("cannot read the open sessions", err)
		return 0, false
	}
	fails, left := 0, 0
	for _, one := range sessions {
		closedAt, expired := m.config.decide(one, m.gapFrom, now.UnixMilli())
		if !expired {
			online++
			continue
		}
		if fails >= maxSweepFails || time.Since(start) > sweepBudget || m.ctx.Err() != nil {
			left++
			continue
		}
		closed, err := m.store.closeSession(m.ctx, one, closedAt)
		switch {
		case err != nil:
			fails++
			m.warn("cannot end a session, trying again in the next pass", err)
		case closed:
			m.count(metricLogouts, nil, 1)
		default: // The player came back in the meantime.
			online++
		}
	}
	if left > 0 {
		m.logger.Info("shushu: %d ended sessions are left for the next pass", left)
	}
	return online, true
}

// discardOld deletes what is left from before a long gap. It reports false if it failed or ran out of time, and goes on
// in the next pass. Harmless if another node already did this: only rows older than the gap are touched.
func (m *Module) discardOld() bool {
	long, err := m.store.gapLongerThan(m.ctx, m.gapFrom, discardGap)
	if err != nil {
		m.warn("cannot discard old rows", err)
		return false
	}
	if long {
		start, deleted := time.Now(), map[string]int64{}
		defer func() {
			if deleted[sessionCollection]+deleted[outboxCollection] > 0 {
				m.logger.Warn("shushu: reporting was off for more than %s, discarded %d open sessions and %d waiting events from before",
					discardGap, deleted[sessionCollection], deleted[outboxCollection])
			}
		}()
		for _, collection := range []string{sessionCollection, outboxCollection} {
			for after := ""; ; {
				n, next, err := m.store.discard(m.ctx, collection, after, m.gapFrom)
				if err != nil {
					m.warn("cannot discard old rows", err)
					return false
				}
				deleted[collection] += n
				if after = next; after == "" {
					break
				}
				if time.Since(start) > m.discardBudget {
					return false
				}
			}
		}
	}
	m.discardedGap = m.gapFrom
	return true
}

// sweep is one pass of the loop: end sessions, and store the online count when a minute begins.
func (m *Module) sweep() {
	online, ok := m.takeOver()
	if !m.leading() {
		for _, name := range []string{metricLeader, metricPending, metricOldest, metricCountAge} {
			m.gauge(name, nil, 0)
		}
		return
	}
	m.gauge(metricLeader, nil, 1)

	now := m.now()
	if minute := now.Truncate(time.Minute); ok && now.Sub(minute) <= countWindow {
		added, err := m.store.addOnlineCount(m.ctx, m.config.region, minute.UnixMilli(), online)
		if err != nil {
			m.warn("cannot store the online count", err)
		} else if added {
			m.lastCount = now
		}
	}
	m.gauge(metricCountAge, nil, now.Sub(m.lastCount).Seconds())

	if dropped, err := m.store.dropOldOnlineCounts(m.ctx, countMaxAge); err != nil {
		m.warn("cannot drop old online counts", err)
	} else if dropped > 0 {
		m.count(metricDropped, nil, dropped)
		m.logger.Warn("shushu: dropped %d online counts that could not be sent within %s", dropped, countMaxAge)
	}
	if n, oldest, err := m.store.backlog(m.ctx); err != nil {
		m.warn("cannot count the waiting events", err)
	} else {
		m.gauge(metricPending, nil, float64(n))
		m.gauge(metricOldest, nil, oldest.Seconds())
		if oldest > backlogWarnAge {
			m.warn("events are piling up", fmt.Errorf("%d waiting, the oldest for %s", n, oldest.Round(time.Second)))
		}
	}
}

// warn logs at most one problem per interval, because an unreachable database fails every pass.
func (m *Module) warn(what string, err error) {
	if m.ctx.Err() != nil || m.now().Before(m.nextWarn) {
		return
	}
	m.nextWarn = m.now().Add(warnInterval)
	m.logger.Warn("shushu: %s: %v", what, err)
}

// errRefused means the receiver answered and did not want the content, as opposed to being unavailable.
var errRefused = errors.New("refused")

// sendPending sends everything that is waiting, unless a recent failure asks for a pause.
func (m *Module) sendPending() {
	if m.failures > 0 && !m.leading() { // The node that leads now counts for itself.
		m.failures = 0
		m.gauge(metricFailures, nil, 0)
	}
	for m.leading() && m.clean.Load() && m.ctx.Err() == nil && !m.now().Before(m.nextSend) {
		batch, err := m.store.pending(m.ctx, sendBatch)
		if err != nil {
			m.sendFailed(err)
			return
		}
		if len(batch) == 0 {
			return
		}
		if err = m.sendBatch(batch); err != nil {
			m.sendFailed(err)
			return
		}
		m.backoff = 0
		if m.failures > 0 {
			m.logger.Info("shushu: sending works again after %d failures", m.failures)
			m.failures = 0
			m.gauge(metricFailures, nil, 0)
		}
	}
}

func (m *Module) sendFailed(err error) {
	if m.ctx.Err() != nil {
		return
	}
	m.backoff = min(max(m.backoff*2, minBackoff), maxBackoff)
	m.nextSend = m.now().Add(m.backoff)
	m.failures++
	m.count(metricSendErrors, nil, 1)
	m.gauge(metricFailures, nil, float64(m.failures))
	m.logger.Warn("shushu: sending failed %d times in a row, trying again in %s: %v", m.failures, m.backoff, err)
}

func (m *Module) sendBatch(batch []pending) error {
	records, rows := make([]map[string]any, 0, len(batch)), make([]pending, 0, len(batch))
	var unwanted []pending
	for _, p := range batch {
		record, err := m.config.record(p.value)
		if err != nil {
			if err := m.putAside(p, err); err != nil {
				return err
			}
			continue
		}
		if record == nil {
			unwanted = append(unwanted, p)
			continue
		}
		records, rows = append(records, record), append(rows, p)
	}
	if len(unwanted) > 0 {
		if err := m.store.deletePending(m.ctx, unwanted); err != nil {
			return err
		}
	}
	if len(records) == 0 {
		return nil
	}
	err := m.post(records)
	if err == nil {
		return m.sent(rows)
	}
	if !errors.Is(err, errRefused) || len(records) == 1 {
		return err
	}

	// One bad event is enough for the receiver to refuse them all. Find it, but only blame an event if others get
	// through: when all are refused the reason is elsewhere, such as a wrong APPID, and nothing may be put aside.
	refused, accepted := map[int]error{}, 0
	for i := range records {
		switch one := m.post(records[i : i+1]); {
		case one == nil:
			if err := m.sent(rows[i : i+1]); err != nil {
				return err
			}
			accepted++
		case errors.Is(one, errRefused):
			refused[i] = one
		default:
			return one
		}
	}
	if accepted == 0 {
		return err
	}
	for i, reason := range refused {
		if err := m.putAside(rows[i], reason); err != nil {
			return err
		}
	}
	return nil
}

func (m *Module) sent(rows []pending) error {
	m.count(metricSent, nil, int64(len(rows)))
	return m.store.deletePending(m.ctx, rows)
}

func (m *Module) putAside(p pending, reason error) error {
	if err := m.store.putAside(m.ctx, p); err != nil {
		return err
	}
	m.count(metricRejected, nil, 1)
	m.logger.Error("shushu: event %s put aside in %s: %v", p.key, rejectedCollection, reason)
	return nil
}

func (m *Module) post(records []map[string]any) error {
	body, err := json.Marshal(records)
	if err != nil {
		return err
	}
	req, err := http.NewRequestWithContext(m.ctx, http.MethodPost, m.config.url, bytes.NewReader(body))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json; charset=utf-8")
	if m.config.headerName != "" {
		req.Header.Set(m.config.headerName, m.config.headerValue)
	}
	resp, err := m.client.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	answer, err := io.ReadAll(io.LimitReader(resp.Body, 4096))
	if err != nil {
		return err
	}
	switch resp.StatusCode {
	case http.StatusOK:
	case http.StatusBadRequest, http.StatusRequestEntityTooLarge, http.StatusUnprocessableEntity:
		return fmt.Errorf("%w: status %d", errRefused, resp.StatusCode)
	default:
		return fmt.Errorf("status %d", resp.StatusCode)
	}
	var result struct {
		Code *int   `json:"code"`
		Msg  string `json:"msg"`
	}
	if err := json.Unmarshal(answer, &result); err != nil || result.Code == nil {
		// Something else answered, such as a proxy or a login page.
		return errors.New("the answer has no code")
	}
	if *result.Code != 0 {
		return fmt.Errorf("%w: code %d: %.200s", errRefused, *result.Code, result.Msg)
	}
	return nil
}
