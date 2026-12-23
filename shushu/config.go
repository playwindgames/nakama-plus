package shushu

import (
	"fmt"
	"net/http"
	"net/url"
	"regexp"
	"strconv"
	"strings"
	"time"

	// Embedded so the configured timezone resolves even when the image ships without tzdata.
	_ "time/tzdata"
)

// Keys read from the server configuration's runtime.env. Changing them requires a restart, not a rebuild.
const (
	EnvEnabled   = "shushu_enabled"    // true or 1 enables the module, and session rows in the runtime code. Default off.
	EnvReportURL = "shushu_report_url" // Complete address of the receiver, for example https://host/sync_json.
	EnvAppID     = "shushu_app_id"     // Project APPID.
	EnvHeader    = "shushu_header"     // Optional "Name: value" sent with every request, for a receiver that needs a credential.
	EnvRegion    = "shushu_region"     // Region reported with every event.
	EnvTimezone  = "shushu_timezone"   // Timezone of reported times. Default Asia/Taipei (UTC+8).

	EnvLogoutSec = "shushu_logout_sec" // A player in the background is logged out after this time. Default 60.
	EnvSilentSec = "shushu_silent_sec" // A player who left without a notice is logged out after this time. Default 85.

	EnvLogoutEvent = "shushu_logout_event" // Default logout.
	EnvCCUEvent    = "shushu_ccu_event"    // Default ccu.
	EnvCCUIDKey    = "shushu_ccu_id_key"   // #account_id or #distinct_id (default). Events without any identity are refused.
	EnvCCUID       = "shushu_ccu_id"       // Identity of the online count. Default ccu-<region>.

	// Comma separated own=reported pairs, for example "logout.session_id=sid,ccu.region=". An empty name leaves the
	// property out. The own names are the keys of defaultPropNames.
	EnvPropNames = "shushu_prop_names"

	// EnvReady is set by this module, never by an operator. It tells the runtime code that this server sends what it
	// stores, and which windows apply: "<logout seconds>,<silent seconds>". A server without this module never sets it,
	// so events cannot pile up because of a configuration that is ahead of the image.
	EnvReady = "shushu_engine_ready"
)

// silentMargin covers a client that contacts the server every 20 seconds, plus its retry delay and latency. With less,
// a player who comes back after 59 seconds could already have been logged out.
const silentMargin = 25 * time.Second

var defaultPropNames = map[string]string{
	"logout.session_id":  "session_id",
	"logout.login_time":  "login_time",
	"logout.duration":    "online_duration",
	"logout.region":      "region",
	"logout.platform":    "platform",
	"logout.device_id":   "device_id",
	"logout.app_version": "app_version",
	"ccu.region":         "region",
	"ccu.count":          "online_count",
	"ccu.time":           "stat_time",
}

var nameRegexp = regexp.MustCompile(`^[A-Za-z][A-Za-z0-9_]{0,49}$`)

type config struct {
	url         string
	appID       string
	headerName  string
	headerValue string
	region      string
	location    *time.Location
	zoneOffset  float64
	logoutAfter time.Duration
	silentAfter time.Duration
	logoutEvent string
	ccuEvent    string
	ccuIDKey    string
	ccuID       string
	propNames   map[string]string
}

func (c *config) propName(own string) string {
	if name, ok := c.propNames[own]; ok {
		return name
	}
	return defaultPropNames[own]
}

func (c *config) ready() string {
	return fmt.Sprintf("%d,%d", int(c.logoutAfter/time.Second), int(c.silentAfter/time.Second))
}

// parseConfig returns nil if the module is disabled. Every error names the offending key.
func parseConfig(env map[string]string) (*config, error) {
	get := func(key, def string) string {
		if v := strings.TrimSpace(env[key]); v != "" {
			return v
		}
		return def
	}
	enabled, err := strconv.ParseBool(get(EnvEnabled, "false"))
	if err != nil {
		return nil, fmt.Errorf("shushu: %s must be true or false, got %q", EnvEnabled, env[EnvEnabled])
	}
	if !enabled {
		return nil, nil
	}

	c := &config{url: get(EnvReportURL, ""), appID: get(EnvAppID, ""), region: get(EnvRegion, ""), propNames: map[string]string{}}
	if u, err := url.Parse(c.url); err != nil || u.Host == "" || (u.Scheme != "http" && u.Scheme != "https") {
		return nil, fmt.Errorf("shushu: %s must be an http or https address", EnvReportURL)
	}
	if c.appID == "" {
		return nil, fmt.Errorf("shushu: %s is required", EnvAppID)
	}
	if c.region == "" {
		return nil, fmt.Errorf("shushu: %s is required", EnvRegion)
	}
	if raw := get(EnvHeader, ""); raw != "" {
		name, value, ok := strings.Cut(raw, ":")
		c.headerName, c.headerValue = http.CanonicalHeaderKey(strings.TrimSpace(name)), strings.TrimSpace(value)
		if !ok || c.headerName == "" || strings.ContainsAny(c.headerName, " \t") || c.headerValue == "" {
			return nil, fmt.Errorf("shushu: %s must look like \"Name: value\"", EnvHeader)
		}
	}

	tz := get(EnvTimezone, "Asia/Taipei")
	if c.location, err = time.LoadLocation(tz); err != nil {
		return nil, fmt.Errorf("shushu: %s is not a known timezone: %q", EnvTimezone, tz)
	}
	_, offset := time.Now().In(c.location).Zone()
	c.zoneOffset = float64(offset) / 3600

	if c.logoutAfter, err = parseSeconds(EnvLogoutSec, get(EnvLogoutSec, "60"), 10, 3600); err != nil {
		return nil, err
	}
	if c.silentAfter, err = parseSeconds(EnvSilentSec, get(EnvSilentSec, "85"), 10, 7200); err != nil {
		return nil, err
	}
	if c.silentAfter < c.logoutAfter+silentMargin {
		return nil, fmt.Errorf("shushu: %s must be at least %s longer than %s", EnvSilentSec, silentMargin, EnvLogoutSec)
	}

	c.logoutEvent, c.ccuEvent = get(EnvLogoutEvent, "logout"), get(EnvCCUEvent, "ccu")
	for key, name := range map[string]string{EnvLogoutEvent: c.logoutEvent, EnvCCUEvent: c.ccuEvent} {
		if !nameRegexp.MatchString(name) {
			return nil, fmt.Errorf("shushu: %s is not a valid event name: %q", key, name)
		}
	}
	c.ccuIDKey, c.ccuID = get(EnvCCUIDKey, "#distinct_id"), get(EnvCCUID, "ccu-"+c.region)
	if c.ccuIDKey != "#distinct_id" && c.ccuIDKey != "#account_id" {
		return nil, fmt.Errorf("shushu: %s must be #account_id or #distinct_id, got %q", EnvCCUIDKey, c.ccuIDKey)
	}
	for _, pair := range strings.Split(env[EnvPropNames], ",") {
		if pair = strings.TrimSpace(pair); pair == "" {
			continue
		}
		own, name, ok := strings.Cut(pair, "=")
		own, name = strings.TrimSpace(own), strings.TrimSpace(name)
		if _, known := defaultPropNames[own]; !ok || !known || (name != "" && !nameRegexp.MatchString(name)) {
			return nil, fmt.Errorf("shushu: %s has an invalid entry %q", EnvPropNames, pair)
		}
		c.propNames[own] = name
	}
	return c, nil
}

func parseSeconds(key, raw string, min, max int) (time.Duration, error) {
	v, err := strconv.Atoi(raw)
	if err != nil || v < min || v > max {
		return 0, fmt.Errorf("shushu: %s must be a whole number of seconds between %d and %d, got %q", key, min, max, raw)
	}
	return time.Duration(v) * time.Second, nil
}
