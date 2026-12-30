package shushu

import (
	"strings"
	"testing"
	"time"
)

func validEnv(over map[string]string) map[string]string {
	env := map[string]string{
		EnvEnabled:   "true",
		EnvReportURL: "http://127.0.0.1:1/sync_json",
		EnvAppID:     "app",
		EnvRegion:    "TW",
		EnvServerID:  "1001",
		EnvCCUIDKey:  "#distinct_id",
		EnvCCUID:     "ccu-TW",
	}
	for k, v := range over {
		env[k] = v
	}
	return env
}

func TestConfigDisabledByDefault(t *testing.T) {
	for _, v := range []string{"", "false", "0", " "} {
		c, err := parseConfig(map[string]string{EnvEnabled: v, EnvReportURL: "not a url"})
		if c != nil || err != nil {
			t.Fatalf("%q: got %v, %v", v, c, err)
		}
	}
}

func TestConfigDefaults(t *testing.T) {
	c, err := parseConfig(validEnv(nil))
	if err != nil {
		t.Fatal(err)
	}
	if c.logoutAfter != 60*time.Second || c.silentAfter != 85*time.Second {
		t.Fatalf("windows: %s %s", c.logoutAfter, c.silentAfter)
	}
	if c.logoutEvent != "logout" || c.ccuEvent != "concurrent_connected_users" || c.serverID != 1001 || c.zoneOffset != 8 {
		t.Fatalf("events %s %s, server %d, offset %v", c.logoutEvent, c.ccuEvent, c.serverID, c.zoneOffset)
	}
	// Not in the event table agreed with the analytics side, which refuses names it does not know.
	if got := c.propName("logout.session_id"); got != "" {
		t.Fatalf("reported by default as %q", got)
	}
}

func TestConfigPropNames(t *testing.T) {
	c, err := parseConfig(validEnv(map[string]string{EnvPropNames: "logout.session_id=sid, ccu.region="}))
	if err != nil {
		t.Fatal(err)
	}
	if c.propName("logout.session_id") != "sid" || c.propName("ccu.region") != "" || c.propName("ccu.count") != "onlinecnt" {
		t.Fatalf("names: %v", c.propNames)
	}
}

func TestConfigRejects(t *testing.T) {
	for key, bad := range map[string][]string{
		EnvEnabled:     {"yes please"},
		EnvReportURL:   {"", "127.0.0.1", "ftp://x/y"},
		EnvAppID:       {""},
		EnvRegion:      {""},
		EnvTimezone:    {"Mars/Base"},
		EnvLogoutSec:   {"5", "x"},
		EnvSilentSec:   {"70", "x"}, // Less than logout + 25: a player who is only slow to come back would be logged out.
		EnvServerID:    {"", "TW", "1.5", "-1"},
		EnvCCUTimeUnit: {"minutes"},
		EnvCCUIDKey:    {"", "account"},
		EnvCCUID:       {""},
		EnvLogoutEvent: {"1x", "a b"},
		EnvPropNames:   {"nope=x", "logout.session_id=1x", "logout.session_id"},
		EnvHeader:      {"no colon"},
	} {
		for _, v := range bad {
			_, err := parseConfig(validEnv(map[string]string{key: v}))
			if err == nil || !strings.Contains(err.Error(), key) {
				t.Errorf("%s=%q: error %v does not name the key", key, v, err)
			}
		}
	}
	// The value of the header is a credential and must not reach the log.
	_, err := parseConfig(validEnv(map[string]string{EnvHeader: "s3cret"}))
	if err == nil || strings.Contains(err.Error(), "s3cret") {
		t.Errorf("header error: %v", err)
	}
}
