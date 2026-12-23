package shushu

import "testing"

const t0 = int64(1_800_000_000_000)

func testConfig(t *testing.T) *config {
	t.Helper()
	c, err := parseConfig(validEnv(nil))
	if err != nil {
		t.Fatal(err)
	}
	return c
}

func TestDecide(t *testing.T) {
	const sec = 1000
	contact := func(at int64) session {
		return session{openedAt: t0 - 600*sec, heartbeatAt: at, acquiredAt: t0 - 600*sec}
	}
	background := func(at int64) session {
		s := contact(at - 3*sec)
		s.released, s.releasedAt = true, at
		return s
	}
	for _, tc := range []struct {
		name    string
		s       session
		after   int64 // Seconds since t0.
		expired bool
		closed  int64 // Seconds since t0.
	}{
		{"background 59", background(t0), 59, false, 0},
		{"background 60", background(t0), 60, true, 60},
		{"background 300", background(t0), 300, true, 60},
		{"silent 60", contact(t0), 60, false, 0},
		{"silent 84", contact(t0), 84, false, 0},
		{"silent 85", contact(t0), 85, true, 60},
		// A node running the previous version drops the time from the object.
		{"released without a time 84", session{openedAt: t0, heartbeatAt: t0, released: true}, 84, false, 0},
		{"released without a time 85", session{openedAt: t0, heartbeatAt: t0, released: true}, 85, true, 60},
		{"business request is a contact", session{openedAt: t0 - 99*sec, activeAt: t0}, 84, false, 0},
		{"unreadable login session falls back to the opening", session{openedAt: t0}, 84, false, 0},
		{"deleted account", session{openedAt: t0, heartbeatAt: t0, gone: true}, 5, true, 5},
		{"never before it was opened", session{openedAt: t0 + 100*sec, released: true, releasedAt: t0}, 200, true, 100},
	} {
		closed, expired := testConfig(t).decide(tc.s, 0, t0+tc.after*sec)
		if expired != tc.expired || (expired && closed != t0+tc.closed*sec) {
			t.Errorf("%s: expired %v closed %+d s", tc.name, expired, (closed-t0)/sec)
		}
	}
}

// Rows stay behind when reporting is switched off, while the players keep playing. Once it is switched on again those
// sessions must end where reporting stopped, not weeks later.
func TestDecideAfterReportingWasOff(t *testing.T) {
	const minute = 60_000
	c := testConfig(t)
	stale := session{openedAt: t0 - 30*minute, heartbeatAt: t0 + 5000*minute}
	closed, expired := c.decide(stale, t0, t0+5000*minute)
	if !expired || closed != t0+minute {
		t.Fatalf("stale row: %v %d", expired, closed-t0)
	}
	// After an outage there is no contact beyond the gap, and sessions opened later are not affected.
	outage := session{openedAt: t0 - 30*minute, heartbeatAt: t0 - 20_000}
	if closed, expired = c.decide(outage, t0, t0+60*minute); !expired || closed != t0+40_000 {
		t.Fatalf("outage: %v %d", expired, closed-t0)
	}
	fresh := session{openedAt: t0 + 5000*minute, heartbeatAt: t0 + 5000*minute}
	if _, expired = c.decide(fresh, t0, t0+5000*minute); expired {
		t.Fatal("fresh session was closed")
	}
}
