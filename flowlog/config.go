package flowlog

import (
	"fmt"
	"net"
	"strconv"
	"strings"
	"time"

	// Embedded so the configured timezone resolves even when the image ships without tzdata.
	_ "time/tzdata"
)

// Keys read from the server configuration's runtime.env. Changing them requires a restart, not a rebuild.
const (
	EnvUDPAddr         = "flowlog_udp_addr"             // host:port of the log server. Empty disables the module.
	EnvOnlineInterval  = "flowlog_online_interval_sec"  // Interval between online count lines. Default 60.
	EnvReconnectWindow = "flowlog_reconnect_window_sec" // How long a player may be gone before a logout is sent. Default 60.
	EnvShutdownTimeout = "flowlog_shutdown_timeout_sec" // Upper bound for flushing logouts on shutdown. Default 5.
	EnvTimezone        = "flowlog_timezone"             // Timezone of dtEventTime. Default Asia/Taipei (UTC+8).
	EnvZoneAreaID      = "flowlog_zone_area_id"         // zoneareaid column of the online count line.

	// Comma separated login channels that get an online count line of their own. Clients choose the value they report, so
	// anything not listed is counted as "other". If empty, the login_channel column is left empty for everyone.
	EnvChannels = "flowlog_channels"

	// Who fills registernum, the number of players who finished creating a character, in the online count line:
	//   empty        nobody (default)
	//   node names   comma separated; each listed node fills it on one line per interval, so a receiver can sum lines
	//   *            every node fills it on every line, for a receiver that reads the latest line
	EnvRegisterNumNodes    = "flowlog_registernum_nodes"
	EnvRegisterNumInterval = "flowlog_registernum_interval_sec" // Interval between counts. Default 600.
)

type config struct {
	addr            string
	onlineInterval  time.Duration
	reconnectWindow time.Duration
	shutdownTimeout time.Duration
	location        *time.Location
	zoneAreaID      string
	channels        map[string]bool

	registerNumEveryLine bool
	registerNumNodes     map[string]bool
	registerNumInterval  time.Duration
}

// parseConfig returns nil if the module is disabled. Every error names the offending key.
func parseConfig(env map[string]string) (*config, error) {
	addr := strings.TrimSpace(env[EnvUDPAddr])
	if addr == "" {
		return nil, nil
	}
	host, port, err := net.SplitHostPort(addr)
	if err != nil || host == "" {
		return nil, fmt.Errorf("flowlog: %s must be host:port, got %q", EnvUDPAddr, addr)
	}
	if p, err := strconv.Atoi(port); err != nil || p < 1 || p > 65535 {
		return nil, fmt.Errorf("flowlog: %s must have a port between 1 and 65535, got %q", EnvUDPAddr, addr)
	}

	c := &config{addr: addr, zoneAreaID: sanitizeField(strings.TrimSpace(env[EnvZoneAreaID]))}
	if c.onlineInterval, err = parseSeconds(env, EnvOnlineInterval, 60, 1, 3600); err != nil {
		return nil, err
	}
	if c.reconnectWindow, err = parseSeconds(env, EnvReconnectWindow, 60, 1, 3600); err != nil {
		return nil, err
	}
	if c.shutdownTimeout, err = parseSeconds(env, EnvShutdownTimeout, 5, 1, 60); err != nil {
		return nil, err
	}
	if c.registerNumInterval, err = parseSeconds(env, EnvRegisterNumInterval, 600, 10, 86400); err != nil {
		return nil, err
	}
	c.channels = make(map[string]bool)
	for _, name := range strings.Split(env[EnvChannels], ",") {
		if name = strings.TrimSpace(name); name == "" {
			continue
		}
		if name != sanitizeField(name) {
			return nil, fmt.Errorf("flowlog: %s must not contain separators or line breaks, got %q", EnvChannels, name)
		}
		c.channels[name] = true
	}
	c.registerNumNodes = make(map[string]bool)
	for _, name := range strings.Split(env[EnvRegisterNumNodes], ",") {
		switch name = strings.TrimSpace(name); name {
		case "":
		case "*":
			c.registerNumEveryLine = true
		default:
			c.registerNumNodes[name] = true
		}
	}
	if c.registerNumEveryLine && len(c.registerNumNodes) > 0 {
		return nil, fmt.Errorf("flowlog: %s must be either * or a list of node names, got %q", EnvRegisterNumNodes, env[EnvRegisterNumNodes])
	}
	tz := strings.TrimSpace(env[EnvTimezone])
	if tz == "" {
		tz = "Asia/Taipei"
	}
	if c.location, err = time.LoadLocation(tz); err != nil {
		return nil, fmt.Errorf("flowlog: %s is not a known timezone: %q", EnvTimezone, tz)
	}
	return c, nil
}

func parseSeconds(env map[string]string, key string, def, min, max int) (time.Duration, error) {
	raw := strings.TrimSpace(env[key])
	if raw == "" {
		return time.Duration(def) * time.Second, nil
	}
	v, err := strconv.Atoi(raw)
	if err != nil || v < min || v > max {
		return 0, fmt.Errorf("flowlog: %s must be a whole number of seconds between %d and %d, got %q", key, min, max, raw)
	}
	return time.Duration(v) * time.Second, nil
}
