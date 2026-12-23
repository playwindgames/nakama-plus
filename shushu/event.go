package shushu

import (
	"encoding/json"
	"fmt"
	"time"

	"github.com/gofrs/uuid/v5"
)

const (
	kindLogout = "logout"
	kindCCU    = "ccu"

	timeLayout = "2006-01-02 15:04:05.000"
)

// event is what the outbox stores. It holds plain facts; names and formats are applied when it is sent, so a corrected
// configuration also applies to events that are already waiting. Times are Unix milliseconds.
type event struct {
	Kind string `json:"kind"`

	SessionID string `json:"sid,omitempty"`
	UserID    string `json:"uid,omitempty"`
	OpenedAt  int64  `json:"openedAt,omitempty"`
	ClosedAt  int64  `json:"closedAt,omitempty"`
	Platform  string `json:"platform,omitempty"`
	Device    string `json:"device,omitempty"`
	Version   string `json:"version,omitempty"`

	Region string `json:"region,omitempty"`
	Minute int64  `json:"minute,omitempty"`
	Count  int    `json:"count"`
}

var eventNamespace = uuid.NewV5(uuid.NamespaceDNS, "shushu.nakama-plus")

// eventID never changes for the same fact, so the receiver can drop repeated deliveries.
func eventID(kind, key string) uuid.UUID {
	return uuid.NewV5(eventNamespace, kind+"/"+key)
}

// record builds what the receiver expects for one stored event.
func (c *config) record(raw []byte) (map[string]any, error) {
	var e event
	if err := json.Unmarshal(raw, &e); err != nil {
		return nil, err
	}
	data := map[string]any{"#type": "track"}
	props := map[string]any{"#zone_offset": c.zoneOffset}
	set := func(own string, value any) {
		if name := c.propName(own); name != "" && value != "" {
			props[name] = value
		}
	}
	switch e.Kind {
	case kindLogout:
		if e.SessionID == "" || e.UserID == "" || e.OpenedAt <= 0 || e.ClosedAt < e.OpenedAt {
			return nil, fmt.Errorf("incomplete logout")
		}
		data["#account_id"] = e.UserID
		data["#event_name"] = c.logoutEvent
		data["#time"] = c.format(e.ClosedAt)
		data["#uuid"] = eventID(kindLogout, e.SessionID).String()
		set("logout.session_id", e.SessionID)
		set("logout.login_time", c.format(e.OpenedAt))
		set("logout.duration", (e.ClosedAt-e.OpenedAt)/1000)
		set("logout.region", c.region)
		set("logout.platform", e.Platform)
		set("logout.device_id", e.Device)
		set("logout.app_version", e.Version)
	case kindCCU:
		data[c.ccuIDKey] = c.ccuID
		data["#event_name"] = c.ccuEvent
		data["#time"] = c.format(e.Minute)
		data["#uuid"] = eventID(kindCCU, fmt.Sprintf("%s/%d", e.Region, e.Minute)).String()
		set("ccu.region", c.region)
		set("ccu.count", e.Count)
		set("ccu.time", c.format(e.Minute))
	default:
		return nil, fmt.Errorf("unknown kind %q", e.Kind)
	}
	data["properties"] = props
	return map[string]any{"appid": c.appID, "data": data}, nil
}

func (c *config) format(ms int64) string {
	return time.UnixMilli(ms).In(c.location).Format(timeLayout)
}
