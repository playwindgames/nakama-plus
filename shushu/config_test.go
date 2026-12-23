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
	if c.ccuIDKey != "#distinct_id" || c.ccuID != "ccu-TW" || c.zoneOffset != 8 {
		t.Fatalf("ccu identity %s=%s, offset %v", c.ccuIDKey, c.ccuID, c.zoneOffset)
	}
	if got := c.propName("logout.session_id"); got != "session_id" {
		t.Fatalf("default property name: %q", got)
	}
}

func TestConfigPropNames(t *testing.T) {
	c, err := parseConfig(validEnv(map[string]string{EnvPropNames: "logout.session_id=sid, ccu.region="}))
	if err != nil {
		t.Fatal(err)
	}
	if c.propName("logout.session_id") != "sid" || c.propName("ccu.region") != "" || c.propName("ccu.count") != "online_count" {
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
		EnvCCUIDKey:    {"account"},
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
