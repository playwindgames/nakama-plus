package shushu

import "time"

// reportingGap is how long nobody may have held the lease before reporting counts as having been switched off.
const reportingGap = 10 * time.Minute

// session is an open session together with what the login session and commit metadata say about its player. Times are
// Unix milliseconds, 0 if unknown.
type session struct {
	userID  string
	version string // Storage version of the session row.

	openedAt    int64
	gone        bool // The player's objects no longer exist: the account was deleted.
	released    bool // The client said it went to the background.
	releasedAt  int64
	heartbeatAt int64
	acquiredAt  int64
	activeAt    int64
}

// decide tells whether a session has ended by now, and when. The runtime code applies the same rules when a player
// comes back (src/shushu/online-session.ts in nkmta-backend); keep them in step.
//
// gapFrom is the time reporting stopped before it was last switched on again, or 0.
func (c *config) decide(s session, gapFrom, now int64) (closedAt int64, expired bool) {
	if s.gone {
		return max(now, s.openedAt), true
	}
	lastContact := max(s.openedAt, s.heartbeatAt, s.acquiredAt, s.activeAt)
	leftAt, limit := lastContact, c.silentAfter
	if s.released && s.releasedAt > 0 {
		leftAt, limit = s.releasedAt, c.logoutAfter
	}
	if gapFrom > 0 && s.openedAt < gapFrom && lastContact > gapFrom+reportingGap.Milliseconds() {
		return max(gapFrom+c.logoutAfter.Milliseconds(), s.openedAt), true
	}
	if now-leftAt < limit.Milliseconds() {
		return 0, false
	}
	return max(leftAt+c.logoutAfter.Milliseconds(), s.openedAt), true
}
