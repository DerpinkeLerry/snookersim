// Package liveaim handles optional camera messages for a two-seat snooker room.
// Call Forward from the room's existing serialized event loop or under its lock.
package liveaim

import (
	"encoding/json"
	"math"
	"net/http"
	"time"
)

func Supported(req *http.Request) bool {
	return req.Header.Get("X-Snooker-Live-Aim") == "1"
}

type Relay struct {
	enabled bool
	start   time.Time
	count   int
}

func New(host, guest bool) *Relay {
	return &Relay{enabled: host && guest}
}

func (r *Relay) Enabled() bool { return r != nil && r.enabled }

type camera struct {
	Angle     *float64 `json:"angle"`
	Elevation *float64 `json:"elevation"`
	Zoom      *float64 `json:"zoom"`
	SpinX     *float64 `json:"spinX"`
	SpinY     *float64 `json:"spinY"`
	Pull      *float64 `json:"pull"`
}

func (c camera) valid() bool {
	if c.Angle == nil || c.Elevation == nil || c.Zoom == nil ||
		c.SpinX == nil || c.SpinY == nil || c.Pull == nil {
		return false
	}
	x, y := *c.SpinX, *c.SpinY
	return math.Abs(*c.Angle) <= math.Pi && *c.Elevation >= 0.22 && *c.Elevation <= 0.40 &&
		*c.Zoom >= 1 && *c.Zoom <= 2.5 && x*x+y*y <= 1.00001 && *c.Pull >= 0 && *c.Pull <= 1
}

// Forward returns a text frame for seat 1-sender, or nil to silently drop.
// All routing arguments come from server state. Pass the original JSON frame.
func (r *Relay) Forward(raw []byte, roomID string, revision, active, sender int, idle bool) []byte {
	if !r.Enabled() || !idle || roomID == "" || sender < 0 || sender > 1 ||
		active != sender || len(raw) > 1024 {
		return nil
	}
	now := time.Now()
	if now.Sub(r.start) >= time.Second {
		r.start, r.count = now, 0
	}
	if r.count >= 24 {
		return nil
	}
	r.count++
	var msg struct {
		Type     string `json:"type"`
		RoomID   string `json:"roomId"`
		Revision *int   `json:"revision"`
		Aim      camera `json:"aim"`
	}
	if json.Unmarshal(raw, &msg) != nil || msg.Type != "aim" || msg.RoomID != roomID ||
		msg.Revision == nil || *msg.Revision != revision || !msg.Aim.valid() {
		return nil
	}
	out, err := json.Marshal(struct {
		Type     string `json:"type"`
		RoomID   string `json:"roomId"`
		Revision int    `json:"revision"`
		Actor    int    `json:"actor"`
		Aim      camera `json:"aim"`
	}{"aim", roomID, revision, sender, msg.Aim})
	if err != nil {
		return nil
	}
	return out
}
