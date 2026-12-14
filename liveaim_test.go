package main

import (
	"fmt"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/gorilla/websocket"
)

// Live opponent view (Live-Aim-Relay.md).

var aimHeader = http.Header{"X-Snooker-Live-Aim": {"1"}}

func lobbyWith(t *testing.T, url, name string, hdr http.Header) *tclient {
	t.Helper()
	c, err := tryDial(t, url, hdr, websocket.Dialer{HandshakeTimeout: waitFor})
	if err != nil {
		t.Fatal(err)
	}
	c.send(`{"type":"hello","version":1,"name":%q}`, name)
	c.expect("welcome")
	c.expect("rooms")
	return c
}

// aimMatch starts a match; each side sends the live-aim header if asked.
func aimMatch(t *testing.T, ts *testServer, hostHdr, guestHdr http.Header) (h, g *tclient, room string, hs, gs msg) {
	t.Helper()
	h = lobbyWith(t, ts.wsURL, "Alex", hostHdr)
	g = lobbyWith(t, ts.wsURL, "Sam", guestHdr)
	h.send(`{"type":"create"}`)
	room = h.expect("waiting").str("roomId")
	g.expect("rooms")
	g.send(`{"type":"join","roomId":%q}`, room)
	return h, g, room, h.expect("start"), g.expect("start")
}

const zeroAim = `{"angle":0,"elevation":0.22,"zoom":1,"spinX":0,"spinY":0,"pull":0}`

func sendAim(c *tclient, room string, rev int64, aim string) {
	c.t.Helper()
	c.send(`{"type":"aim","roomId":%q,"revision":%d,"aim":%s}`, room, rev, aim)
}

func expectAim(t *testing.T, c *tclient, room string, rev int64, actor int, aim string) {
	t.Helper()
	m := c.expect("aim")
	if m.str("roomId") != room || m.num("revision") != rev || m.num("actor") != int64(actor) {
		t.Fatalf("aim event %s", m)
	}
	if _, ok := m.m["actor"]; !ok {
		t.Fatalf("actor missing: %s", m)
	}
	assertSameJSON(t, m.rawField("aim"), aim)
}

func TestLiveAimNegotiation(t *testing.T) {
	cases := []struct {
		name        string
		host, guest http.Header
		want        bool
	}{
		{"both", aimHeader, aimHeader, true},
		{"legacy guest", aimHeader, nil, false},
		{"legacy host", nil, aimHeader, false},
		{"neither", nil, nil, false},
		{"header not 1", http.Header{"X-Snooker-Live-Aim": {"true"}}, aimHeader, false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			ts := startServer(t, nil)
			h, g, room, hs, gs := aimMatch(t, ts, tc.host, tc.guest)
			for _, s := range []msg{hs, gs} {
				_, present := s.m["liveAim"]
				if tc.want && s.rawField("liveAim") != "true" || !tc.want && present {
					t.Fatalf("start %s", s)
				}
			}
			sendAim(h, room, 0, zeroAim)
			if tc.want {
				expectAim(t, g, room, 0, 0, zeroAim)
			} else {
				g.expectSilence(100 * time.Millisecond)
			}
			h.expectSilence(0) // never an error or an echo
		})
	}
}

func TestLiveAimBothSeatsNoEchoNoCrossRoom(t *testing.T) {
	ts := startServer(t, nil)
	h, g, room, _, _ := aimMatch(t, ts, aimHeader, aimHeader)
	h2, g2, room2, _, _ := aimMatch(t, ts, aimHeader, aimHeader)

	// Seat 0 at revision 0 with zero spin and pull. A forged actor is ignored.
	h.send(`{"type":"aim","roomId":%q,"revision":0,"actor":1,"aim":%s}`, room, zeroAim)
	expectAim(t, g, room, 0, 0, zeroAim)
	h.expectSilence(50 * time.Millisecond)
	h2.expectSilence(0)
	g2.expectSilence(0)
	// Naming another room does nothing.
	sendAim(h, room2, 0, zeroAim)
	h2.expectSilence(50 * time.Millisecond)
	g2.expectSilence(0)
	g.expectSilence(0)

	// Turn passes to seat 1; now only seat 1's samples go through.
	turn(t, h, g, h, room, 0, `{"kind":"shot","angle":0,"power":0.5,"spinX":0,"spinY":0}`, 1)
	aim := `{"angle":-3.14159,"elevation":0.4,"zoom":2.5,"spinX":-0.6,"spinY":0.8,"pull":1}`
	sendAim(g, room, 1, aim)
	expectAim(t, h, room, 1, 1, aim)
	g.expectSilence(50 * time.Millisecond)
	sendAim(h, room, 1, zeroAim) // no longer the active player
	g.expectSilence(50 * time.Millisecond)
	// The other room is unaffected and relays on its own.
	sendAim(h2, room2, 0, zeroAim)
	expectAim(t, g2, room2, 0, 0, zeroAim)
	h.expectSilence(0)
	g.expectSilence(0)
}

func TestLiveAimSamplesThenShot(t *testing.T) {
	ts := startServer(t, nil)
	h, g, room, _, _ := aimMatch(t, ts, aimHeader, aimHeader)
	for i := 0; i < 5; i++ {
		aim := fmt.Sprintf(`{"angle":%g,"elevation":0.3,"zoom":1.2,"spinX":0.1,"spinY":-0.3,"pull":0.65}`, 0.1*float64(i))
		sendAim(h, room, 0, aim)
		expectAim(t, g, room, 0, 0, aim)
	}
	h.send(`{"type":"play","roomId":%q,"revision":0,"action":{"kind":"shot","angle":0.4,"power":0.7,"spinX":0,"spinY":0}}`, room)
	id := h.expect("validate").str("actionId")
	sendAim(h, room, 0, zeroAim) // late sample while validating
	h.send(`{"type":"accept","roomId":%q,"revision":0,"actionId":%q}`, room, id)
	h.expect("accepted")
	g.expect("accepted")
	sendAim(h, room, 0, zeroAim) // late sample while the balls roll
	sendAim(h, room, 1, zeroAim)
	h.send(`{"type":"state","roomId":%q,"revision":1,"actionId":%q,"next":1,"winner":null,"game":{"a":1}}`, room, id)
	g.expect("state")
	sendAim(h, room, 1, zeroAim) // before the ack
	g.send(`{"type":"ack","roomId":%q,"revision":1,"actionId":%q}`, room, id)
	h.expect("ready")
	g.expect("ready")
	sendAim(h, room, 1, zeroAim) // after the turn changed
	sendAim(h, room, 0, zeroAim)
	// Exactly one validation and acceptance; no late sample got through.
	h.expectSilence(100 * time.Millisecond)
	g.expectSilence(0)
	// The guest is now active at revision 1, untouched by the samples.
	turn(t, h, g, g, room, 1, `{"kind":"place","x":-1.198,"y":0.145}`, 1)
}

func TestLiveAimInvalidSamplesAreSilent(t *testing.T) {
	ts := startServer(t, nil)
	// Samples before hello and in the lobby are ignored too.
	early := dial(t, ts.wsURL)
	early.send(`{"type":"aim","roomId":"r","revision":0,"aim":%s}`, zeroAim)
	early.expectSilence(50 * time.Millisecond)
	h, g, room, _, _ := aimMatch(t, ts, aimHeader, aimHeader)
	l := lobbyWith(t, ts.wsURL, "Lobby", aimHeader)
	sendAim(l, room, 0, zeroAim)
	l.expectSilence(50 * time.Millisecond)

	bad := []string{
		`{"angle":3.2,"elevation":0.3,"zoom":1,"spinX":0,"spinY":0,"pull":0}`,
		`{"angle":0,"elevation":0.21,"zoom":1,"spinX":0,"spinY":0,"pull":0}`,
		`{"angle":0,"elevation":0.41,"zoom":1,"spinX":0,"spinY":0,"pull":0}`,
		`{"angle":0,"elevation":0.3,"zoom":0.9,"spinX":0,"spinY":0,"pull":0}`,
		`{"angle":0,"elevation":0.3,"zoom":2.6,"spinX":0,"spinY":0,"pull":0}`,
		`{"angle":0,"elevation":0.3,"zoom":1,"spinX":0.8,"spinY":0.7,"pull":0}`,
		`{"angle":0,"elevation":0.3,"zoom":1,"spinX":0,"spinY":0,"pull":1.1}`,
		`{"angle":0,"elevation":0.3,"zoom":1,"spinX":0,"spinY":0,"pull":-0.1}`,
		`{"angle":0,"elevation":0.3,"zoom":1,"spinX":0,"spinY":0}`,
		`{"angle":"0","elevation":0.3,"zoom":1,"spinX":0,"spinY":0,"pull":0}`,
		`{"angle":null,"elevation":0.3,"zoom":1,"spinX":0,"spinY":0,"pull":0}`,
		`{"angle":1e999,"elevation":0.3,"zoom":1,"spinX":0,"spinY":0,"pull":0}`,
		`[1,2,3]`,
		`"aim"`,
	}
	for _, aim := range bad {
		sendAim(h, room, 0, aim)
	}
	sendAim(h, room, 3, zeroAim) // stale revision
	h.send(`{"type":"aim","roomId":%q,"revision":0.0,"aim":%s}`, room, zeroAim)
	h.send(`{"type":"aim","revision":0,"aim":%s}`, zeroAim)
	h.send(`{"type":"aim","roomId":%q,"revision":0,"aim":%s,"pad":%q}`, room, zeroAim, strings.Repeat("x", 1100))
	sendAim(g, room, 0, zeroAim) // out of turn
	// 19 dropped samples: no error, no event, and no abuse disconnect.
	h.expectSilence(100 * time.Millisecond)
	g.expectSilence(0)
	time.Sleep(1100 * time.Millisecond) // the relay's per-second count restarts
	sendAim(h, room, 0, zeroAim)
	expectAim(t, g, room, 0, 0, zeroAim)
	// Plays and errors behave as before.
	h.send(`{"type":"play","roomId":%q,"revision":7,"action":{"kind":"rerack"}}`, room)
	h.expectError(codeStaleRevision)
	turn(t, h, g, h, room, 0, `{"kind":"rerack"}`, 0)
	early.expectSilence(0)
}

func TestLiveAimRateAndAbuseLimit(t *testing.T) {
	ts := startServer(t, func(o *Options) { o.RatePerSec, o.Burst = 20, 40 }) // production limits
	h, g, room, _, _ := aimMatch(t, ts, aimHeader, aimHeader)
	// The phone's 15 samples a second for two seconds, plus normal traffic,
	// stay within every limit.
	for i := 0; i < 30; i++ {
		sendAim(h, room, 0, zeroAim)
		if i%10 == 0 {
			h.send(`{"type":"list"}`)
			h.expect("rooms")
		}
		time.Sleep(time.Second / 15)
	}
	for i := 0; i < 30; i++ {
		g.expect("aim")
	}
	// A burst is cut to the relay's 24 per second, silently.
	time.Sleep(1100 * time.Millisecond)
	for i := 0; i < 100; i++ {
		sendAim(h, room, 0, zeroAim)
	}
	got := 0
	for done := false; !done; {
		select {
		case m := <-g.msgs:
			if m.typ() != "aim" {
				t.Fatalf("unexpected %s", m)
			}
			got++
		case <-time.After(200 * time.Millisecond):
			done = true
		}
	}
	if got != 24 {
		t.Fatalf("burst forwarded %d samples, want 24", got)
	}
	if !h.isOpen() {
		t.Fatal("a burst of 100 samples closed the socket")
	}
	turn(t, h, g, h, room, 0, `{"kind":"rerack"}`, 0)
	// A real flood still trips the abuse limit, and only for that socket.
	for i := 0; i < 1000; i++ {
		if h.ws.WriteMessage(websocket.TextMessage, []byte(`{"type":"aim"}`)) != nil {
			break
		}
	}
	if code := h.expectClosed(); code != closePolicy && code != -1 {
		t.Fatalf("close code %d", code)
	}
	if e := g.expectSkipping("ended"); e.str("reason") != "disconnect" {
		t.Fatalf("ended %s", e)
	}
	ts.waitStats(t, 1, 0)
}

func TestLiveAimSlowReceiver(t *testing.T) {
	ts := startServer(t, func(o *Options) { o.OutQueue = 8 })
	h, g, room, _, _ := aimMatch(t, ts, aimHeader, aimHeader)
	g.hold.Store(true)
	for i := 0; i < 60; i++ {
		sendAim(h, room, 0, zeroAim)
	}
	h.send(`{"type":"play","roomId":%q,"revision":0,"action":{"kind":"shot","angle":0,"power":1,"spinX":0,"spinY":0}}`, room)
	id := h.expect("validate").str("actionId")
	h.send(`{"type":"accept","roomId":%q,"revision":0,"actionId":%q}`, room, id)
	h.expect("accepted")
	h.send(`{"type":"state","roomId":%q,"revision":1,"actionId":%q,"next":1,"winner":null,"game":{"a":1}}`, room, id)
	time.Sleep(100 * time.Millisecond)
	g.hold.Store(false)
	// Match events arrive in order after whatever samples fitted.
	g.expectSkippingAim("accepted")
	g.expect("state")
	g.send(`{"type":"ack","roomId":%q,"revision":1,"actionId":%q}`, room, id)
	if r := h.expect("ready"); r.num("next") != 1 {
		t.Fatalf("ready %s", r)
	}
	g.expect("ready")
	// Cleanup still works.
	h.send(`{"type":"leave","roomId":%q}`, room)
	h.expect("ended")
	g.expect("ended")
	ts.waitStats(t, 2, 0)
}

// expectSkippingAim returns the next message of type typ, skipping aim events.
func (c *tclient) expectSkippingAim(typ string) msg {
	c.t.Helper()
	for {
		m := c.next()
		if m.typ() == typ {
			return m
		}
		if m.typ() != "aim" {
			c.t.Fatalf("got %s, want %q", m, typ)
		}
	}
}

func TestCameraQueueKeepsRoomForMatchEvents(t *testing.T) {
	o := Options{}
	o.setDefaults()
	h := newHub(o)
	c := &client{out: make(chan []byte, 8)}
	for i := 0; i < 10; i++ {
		h.tryQueueCameraText(c, []byte("aim"))
	}
	if len(c.out) != 4 {
		t.Fatalf("camera frames queued: %d, want 4 (half the queue)", len(c.out))
	}
	for i := 0; i < 4; i++ {
		h.sendRaw(c, []byte("event"))
	}
	h.tryQueueCameraText(c, []byte("aim"))
	if len(c.out) != 8 || c.dropping {
		t.Fatalf("queue %d, dropping %v", len(c.out), c.dropping)
	}
	// Match events still disconnect a slow consumer, as before.
	h.sendRaw(c, []byte("event"))
	if !c.dropping {
		t.Fatal("overflowing match event did not mark the slow consumer")
	}
}
