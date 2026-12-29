package shushu

import (
	"bytes"
	"encoding/json"
	"fmt"
	"time"

	"github.com/gofrs/uuid/v5"
)

const (
	kindLogout = "logout"
	kindUser   = "user" // User properties set by the last logout.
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
	// What the player's role looked like when the session ended. Empty if there is no role, or the account was deleted.
	Save save `json:"save"`

	Region string `json:"region,omitempty"`
	Minute int64  `json:"minute,omitempty"`
	Count  int    `json:"count"`
}

// save holds values as the game stored them. Clients write them, so any of them may be missing or of the wrong type.
type save struct {
	Level    any `json:"level"`
	MaxStage any `json:"maxStage"`
	LoginDay any `json:"loginDay"`
	Power    any `json:"power"`
	Name     any `json:"name"`
	Gold     any `json:"gold"`
	Diamond  any `json:"diamond"`
	Stamina  any `json:"stamina"`
}

// orZero fills in what the game stores nothing for: it does so until the first stage is passed or a currency is first
// owned, and reads that as 0. Without a level there is no role, and nothing may be made up.
func (s save) orZero(value any) any {
	if value == nil && s.Level != nil {
		return json.Number("0")
	}
	return value
}

// platforms are the numbers of the event table. The enumeration of the client uses others.
var platforms = map[string]int{"ios": 0, "android": 1, "pc": 2}

const platformOther = 99

var eventNamespace = uuid.NewV5(uuid.NamespaceDNS, "shushu.nakama-plus")

// eventID never changes for the same fact, so the receiver can drop repeated deliveries.
func eventID(kind, key string) uuid.UUID {
	return uuid.NewV5(eventNamespace, kind+"/"+key)
}

// record builds what the receiver expects for one stored event. It returns nil if the configuration leaves nothing to send.
func (c *config) record(raw []byte) (map[string]any, error) {
	var e event
	d := json.NewDecoder(bytes.NewReader(raw))
	d.UseNumber()
	if err := d.Decode(&e); err != nil {
		return nil, err
	}
	data := map[string]any{"#type": "track"}
	props := map[string]any{}
	set := func(own string, value any) {
		if name := c.propName(own); name != "" && value != "" {
			props[name] = value
		}
	}
	number := func(own string, value any) {
		if n, ok := value.(json.Number); ok {
			set(own, n)
		}
	}
	amounts := func(prefix string) {
		for own, value := range map[string]any{"gold": e.Save.Gold, "diamond": e.Save.Diamond, "stamina": e.Save.Stamina} {
			number(prefix+own, e.Save.orZero(value))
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
		set("logout.server_id", c.serverID)
		platform, ok := platforms[e.Platform]
		if !ok {
			platform = platformOther
		}
		set("logout.platform", platform)
		set("logout.device_id", e.Device)
		set("logout.app_version", e.Version)
		number("logout.level", e.Save.Level)
		number("logout.login_day", e.Save.LoginDay)
		number("logout.power", e.Save.Power)
		if name, ok := e.Save.Name.(string); ok {
			set("logout.role_name", name)
		}
		number("logout.max_stage", e.Save.orZero(e.Save.MaxStage))
		amounts("logout.")
	case kindUser:
		if e.SessionID == "" || e.UserID == "" || e.ClosedAt <= 0 {
			return nil, fmt.Errorf("incomplete user properties")
		}
		data["#type"] = "user_set"
		data["#account_id"] = e.UserID
		data["#time"] = c.format(e.ClosedAt)
		data["#uuid"] = eventID(kindUser, e.SessionID).String()
		amounts("user.")
		if len(props) == 0 {
			return nil, nil
		}
	case kindCCU:
		data[c.ccuIDKey] = c.ccuID
		data["#event_name"] = c.ccuEvent
		data["#time"] = c.format(e.Minute)
		data["#uuid"] = eventID(kindCCU, fmt.Sprintf("%s/%d", e.Region, e.Minute)).String()
		set("ccu.region", c.region)
		set("ccu.count", e.Count)
		at := e.Minute / 1000
		if c.ccuTimeMs {
			at = e.Minute
		}
		set("ccu.time", at)
		set("ccu.server_id", c.serverID)
	default:
		return nil, fmt.Errorf("unknown kind %q", e.Kind)
	}
	if e.Kind != kindUser {
		props["#zone_offset"] = c.zoneOffset
	}
	data["properties"] = props
	return map[string]any{"appid": c.appID, "data": data}, nil
}

func (c *config) format(ms int64) string {
	return time.UnixMilli(ms).In(c.location).Format(timeLayout)
}
