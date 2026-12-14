package liveaim

import (
	"encoding/json"
	"strings"
	"testing"
)

const sample = `{"type":"aim","roomId":"r","revision":0,"actor":42,"aim":{"angle":0,"elevation":0.31,"zoom":1,"spinX":0,"spinY":0,"pull":0}}`

func TestForward(t *testing.T) {
	r := New(true, true)
	for seat := 0; seat < 2; seat++ {
		out := r.Forward([]byte(sample), "r", 0, seat, seat, true)
		var event struct {
			Actor    *int   `json:"actor"`
			Revision *int   `json:"revision"`
			Aim      camera `json:"aim"`
		}
		if json.Unmarshal(out, &event) != nil || event.Actor == nil || *event.Actor != seat ||
			event.Revision == nil || *event.Revision != 0 || !event.Aim.valid() {
			t.Fatalf("bad event for seat %d: %s", seat, out)
		}
	}
}

func TestDrop(t *testing.T) {
	r := New(true, true)
	raw := []byte(sample)
	for name, out := range map[string][]byte{
		"legacy":  New(false, true).Forward(raw, "r", 0, 0, 0, true),
		"room":    r.Forward(raw, "other", 0, 0, 0, true),
		"stale":   r.Forward(raw, "r", 1, 0, 0, true),
		"turn":    r.Forward(raw, "r", 0, 1, 0, true),
		"pending": r.Forward(raw, "r", 0, 0, 0, false),
		"range":   r.Forward([]byte(strings.ReplaceAll(sample, `"pull":0`, `"pull":2`)), "r", 0, 0, 0, true),
		"missing": r.Forward([]byte(strings.ReplaceAll(sample, `"spinX":0,`, "")), "r", 0, 0, 0, true),
	} {
		if out != nil {
			t.Errorf("%s unexpectedly forwarded %s", name, out)
		}
	}
}
