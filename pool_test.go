package main

import (
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"sync"
	"testing"
	"time"

	"github.com/gorilla/websocket"
)

// 8-ball pool (Pool-Multiplayer-Server.md).

var (
	poolHeader    = http.Header{"X-Snooker-Pool": {"1"}, "X-Snooker-Pool-Rules": {"2"}}
	poolAimHeader = http.Header{"X-Snooker-Pool": {"1"}, "X-Snooker-Pool-Rules": {"2"}, "X-Snooker-Live-Aim": {"1"}}
	poolV1Header  = http.Header{"X-Snooker-Pool": {"1"}} // an app with pool rules v1
)

// hello connects with the given upgrade headers and returns the welcome.
func hello(t *testing.T, url, name string, hdr http.Header) (*tclient, msg) {
	t.Helper()
	c := dialWith(t, url, hdr)
	c.send(`{"type":"hello","version":1,"name":%q}`, name)
	w := c.expect("welcome")
	c.expect("rooms")
	return c, w
}

func dialWith(t *testing.T, url string, hdr http.Header) *tclient {
	t.Helper()
	c, err := tryDial(t, url, hdr, websocket.Dialer{HandshakeTimeout: waitFor})
	if err != nil {
		t.Fatal(err)
	}
	return c
}

// rooms decodes a rooms message.
func rooms(t *testing.T, m msg) []map[string]any {
	t.Helper()
	var list []map[string]any
	if err := json.Unmarshal(m.m["rooms"], &list); err != nil {
		t.Fatalf("bad rooms %s", m)
	}
	return list
}

// poolMatch creates a pool room and joins it with pool-capable clients.
func poolMatch(t *testing.T, ts *testServer, hostHdr, guestHdr http.Header) (h, g *tclient, room string, hs, gs msg) {
	t.Helper()
	h = lobbyWith(t, ts.wsURL, "Alex", hostHdr)
	g = lobbyWith(t, ts.wsURL, "Jo", guestHdr)
	h.send(`{"type":"create","mode":"pool","poolOptions":{"feet":8,"cloth":"grey"}}`)
	w := h.expect("waiting")
	if w.rawField("seat") != "0" || len(w.m) != 3 {
		t.Fatalf("waiting changed: %s", w)
	}
	room = w.str("roomId")
	g.expect("rooms")
	g.send(`{"type":"join","roomId":%q}`, room)
	return h, g, room, h.expect("start"), g.expect("start")
}

func TestPoolWelcomeNegotiation(t *testing.T) {
	ts := startServer(t, nil)
	cases := []struct {
		name string
		hdr  http.Header
		want bool
	}{
		{"pool", poolHeader, true},
		{"pool and live aim", poolAimHeader, true},
		{"live aim only", aimHeader, false},
		{"legacy", nil, false},
		{"header not 1", http.Header{"X-Snooker-Pool": {"true"}, "X-Snooker-Pool-Rules": {"2"}}, false},
		{"pool rules v1 app", poolV1Header, false},
		{"rules 1", http.Header{"X-Snooker-Pool": {"1"}, "X-Snooker-Pool-Rules": {"1"}}, false},
		{"rules 3", http.Header{"X-Snooker-Pool": {"1"}, "X-Snooker-Pool-Rules": {"3"}}, false},
		{"rules without pool", http.Header{"X-Snooker-Pool-Rules": {"2"}}, false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			_, w := hello(t, ts.wsURL, "Pool", tc.hdr)
			_, present := w.m["poolSupported"]
			_, rules := w.m["poolRulesVersion"]
			if tc.want && (w.rawField("poolSupported") != "true" || w.rawField("poolRulesVersion") != "2") ||
				!tc.want && (present || rules) {
				t.Fatalf("welcome %s", w)
			}
		})
	}
	// The name never grants pool.
	c, _ := hello(t, ts.wsURL, "pool", nil)
	c.send(`{"type":"create","mode":"pool","poolOptions":{"feet":8,"cloth":"grey"}}`)
	c.expectError(codeForbidden)
}

func TestPoolCreateDecoder(t *testing.T) {
	ts := startServer(t, nil)
	c := lobbyWith(t, ts.wsURL, "Alex", poolHeader)
	for _, bad := range []string{
		`{"type":"create","mode":null}`,
		`{"type":"create","mode":""}`,
		`{"type":"create","mode":1}`,
		`{"type":"create","mode":true}`,
		`{"type":"create","mode":["pool"]}`,
		`{"type":"create","mode":{}}`,
		`{"type":"create","mode":"Pool"}`,
		`{"type":"create","mode":"8ball"}`,
		`{"type":"create","mode":"pool "}`,
		`{"type":"create","mode":"pool","poolOptions":{"feet":8,"cloth":"grey"},"rack":[1]}`,
	} {
		c.send("%s", bad)
		c.expectError(codeBadMessage)
	}
	ts.waitStats(t, 1, 0)

	// Explicit and implicit snooker both work, with or without pool support.
	c.send(`{"type":"create","mode":"snooker"}`)
	room := c.expect("waiting").str("roomId")
	c.send(`{"type":"leave","roomId":%q}`, room)
	c.expectSkipping("left")
	legacy := lobby(t, ts.wsURL, "Old")
	legacy.send(`{"type":"create","mode":"snooker"}`)
	legacy.expect("waiting")
	legacy2 := lobby(t, ts.wsURL, "Old2")
	legacy2.send(`{"type":"create","mode":"pool","poolOptions":{"feet":8,"cloth":"grey"}}`)
	legacy2.expectError(codeForbidden)
	legacy2.send(`{"type":"create"}`)
	legacy2.expectSkipping("waiting")
}

func TestPoolLobbyFiltering(t *testing.T) {
	ts := startServer(t, nil)
	sam := lobby(t, ts.wsURL, "Sam") // legacy host
	sam.send(`{"type":"create"}`)
	snookerRoom := sam.expect("waiting").str("roomId")

	watcherNew := lobbyWith(t, ts.wsURL, "New", poolHeader)
	watcherOld := lobby(t, ts.wsURL, "Old")

	alex := lobbyWith(t, ts.wsURL, "Alex", poolHeader)
	alex.send(`{"type":"create","mode":"pool","poolOptions":{"feet":8,"cloth":"grey"}}`)
	poolRoom := alex.expect("waiting").str("roomId")

	// Pushed lists.
	l := rooms(t, watcherNew.expect("rooms"))
	if fmt.Sprint(l[0]["poolOptions"]) != "map[cloth:grey feet:8]" || l[1]["poolOptions"] != nil {
		t.Fatalf("pool options in list %v", l)
	}
	if len(l) != 2 || l[0]["roomId"] != poolRoom || l[0]["mode"] != "pool" ||
		l[1]["roomId"] != snookerRoom || l[1]["mode"] != nil || l[1]["capacity"] != 2.0 || l[0]["players"] != 1.0 {
		t.Fatalf("pool client list %v", l)
	}
	if l := rooms(t, watcherOld.expect("rooms")); len(l) != 1 || l[0]["roomId"] != snookerRoom || l[0]["mode"] != nil {
		t.Fatalf("legacy client list %v", l)
	}
	// Initial lists for fresh connections, and explicit list requests.
	late := lobby(t, ts.wsURL, "Late2")
	late.send(`{"type":"list"}`)
	if l := rooms(t, late.expect("rooms")); len(l) != 1 || l[0]["roomId"] != snookerRoom {
		t.Fatalf("legacy list %v", l)
	}
	lateNew := dialWith(t, ts.wsURL, poolHeader)
	lateNew.send(`{"type":"hello","version":1,"name":"LateNew"}`)
	lateNew.expect("welcome")
	if l := rooms(t, lateNew.expect("rooms")); len(l) != 2 || l[0]["mode"] != "pool" {
		t.Fatalf("initial pool list %v", l)
	}
}

func TestPoolLegacyDirectJoinRefused(t *testing.T) {
	ts := startServer(t, nil)
	alex := lobbyWith(t, ts.wsURL, "Alex", poolHeader)
	alex.send(`{"type":"create","mode":"pool","poolOptions":{"feet":8,"cloth":"grey"}}`)
	room := alex.expect("waiting").str("roomId")

	for _, hdr := range []http.Header{nil, aimHeader, poolV1Header} {
		old := lobbyWith(t, ts.wsURL, "Old", hdr)
		old.send(`{"type":"join","roomId":%q}`, room)
		e := old.expectError(codeForbidden)
		if e.str("roomId") != room {
			t.Fatalf("error %s", e)
		}
		if l := rooms(t, old.expect("rooms")); len(l) != 0 {
			t.Fatalf("legacy sees %v", l)
		}
		alex.expectSilence(50 * time.Millisecond)
	}
	// The table is still open for an updated phone.
	jo := lobbyWith(t, ts.wsURL, "Jo", poolHeader)
	jo.send(`{"type":"join","roomId":%q}`, room)
	alex.expect("start")
	jo.expect("start")
}

func TestPoolStartPayloads(t *testing.T) {
	for _, starter := range []int{0, 1} {
		t.Run(fmt.Sprintf("starter %d", starter), func(t *testing.T) {
			rack := []int{3, 11, 6, 14, 8, 1, 7, 10, 5, 12, 2, 15, 4, 9, 13}
			ts := startServer(t, func(o *Options) {
				o.Draw = func() int { return starter }
				o.PoolRack = func() ([]int, error) { return append([]int(nil), rack...), nil }
			})
			h, g, room, hs, gs := poolMatch(t, ts, poolAimHeader, poolAimHeader)
			want := fmt.Sprintf(`{"type":"start","roomId":%q,"mode":"pool","poolOptions":{"feet":8,"cloth":"grey"},"seat":%%d,"players":["Alex","Jo"],"starter":%d,"revision":0,"rack":[3,11,6,14,8,1,7,10,5,12,2,15,4,9,13],"liveAim":true}`, room, starter)
			if hs.String() != fmt.Sprintf(want, 0) || gs.String() != fmt.Sprintf(want, 1) {
				t.Fatalf("start\n host %s\nguest %s", hs, gs)
			}

			// The starter breaks with a shot at revision 0; seat 0 validates
			// even when seat 1 breaks.
			breaker, other := h, g
			if starter == 1 {
				breaker, other = g, h
			}
			other.send(`{"type":"play","roomId":%q,"revision":0,"action":{"kind":"shot","angle":0,"power":0.95,"spinX":0,"spinY":0}}`, room)
			other.expectError(codeNotYourTurn)
			// Live aim is relayed as in snooker.
			sendAim(breaker, room, 0, zeroAim)
			expectAim(t, other, room, 0, starter, zeroAim)
			turn(t, h, g, breaker, room, 0, `{"kind":"shot","angle":0,"power":0.95,"spinX":0,"spinY":0}`, starter)
		})
	}
}

func TestPoolStartWithoutLiveAim(t *testing.T) {
	ts := startServer(t, nil)
	_, _, _, hs, gs := poolMatch(t, ts, poolAimHeader, poolHeader)
	for _, s := range []msg{hs, gs} {
		if _, ok := s.m["liveAim"]; ok {
			t.Fatalf("start %s", s)
		}
		if _, ok := s.m["cueAngleSupported"]; ok {
			t.Fatalf("start %s", s)
		}
		if s.str("mode") != "pool" || s.rawField("rack") == "" {
			t.Fatalf("start %s", s)
		}
	}
	assertSameJSON(t, hs.rawField("rack"), gs.rawField("rack"))
	checkRack(t, decodeRack(t, hs.rawField("rack")))
}

func TestSnookerStartUnchanged(t *testing.T) {
	ts := startServer(t, nil)
	h, g, room, hs, gs := aimMatch(t, ts, poolHeader, poolHeader)
	for i, s := range []msg{hs, gs} {
		want := fmt.Sprintf(`{"type":"start","roomId":%q,"seat":%d,"players":["Alex","Sam"],"starter":0,"revision":0}`, room, i)
		if s.String() != want {
			t.Fatalf("snooker start %s", s)
		}
	}
	// Snooker actions are still accepted in snooker rooms.
	turn(t, h, g, h, room, 0, `{"kind":"nominate","ball":"blue"}`, 0)
	turn(t, h, g, h, room, 1, `{"kind":"place","x":-5,"y":9}`, 0)
}

func decodeRack(t *testing.T, raw string) []int {
	t.Helper()
	var rack []int
	if err := json.Unmarshal([]byte(raw), &rack); err != nil {
		t.Fatalf("rack %s is not a list of integers", raw)
	}
	return rack
}

func checkRack(t *testing.T, rack []int) {
	t.Helper()
	if len(rack) != 15 {
		t.Fatalf("rack %v has %d balls", rack, len(rack))
	}
	var seen [16]bool
	for _, b := range rack {
		if b < 1 || b > 15 || seen[b] {
			t.Fatalf("rack %v is not 1..15 once each", rack)
		}
		seen[b] = true
	}
	if rack[4] != 8 {
		t.Fatalf("rack %v: eight not at index 4", rack)
	}
	if (rack[10] < 8) == (rack[14] < 8) {
		t.Fatalf("rack %v: back corners %d and %d in the same group", rack, rack[10], rack[14])
	}
}

func TestPoolRackInvariants(t *testing.T) {
	const draws = 20000
	var counts [15][16]int
	starts := map[int]int{}
	for i := 0; i < draws; i++ {
		rack, err := poolRack()
		if err != nil {
			t.Fatal(err)
		}
		checkRack(t, rack)
		for pos, b := range rack {
			counts[pos][b]++
		}
		starts[rack[0]]++
	}
	// Every non-eight ball reaches every position other than the eight's
	// spot. The corners hold one ball from each group, so check only that
	// they vary; the others should be roughly uniform (1/14 each).
	for pos := 0; pos < 15; pos++ {
		if pos == 4 {
			continue
		}
		for b := 1; b <= 15; b++ {
			n := counts[pos][b]
			switch {
			case b == 8 && n != 0:
				t.Fatalf("eight at position %d", pos)
			case b != 8 && n == 0:
				t.Fatalf("ball %d never at position %d", b, pos)
			case b != 8 && pos != 10 && pos != 14 && (n < draws/14*7/10 || n > draws/14*13/10):
				t.Fatalf("ball %d at position %d %d times in %d draws", b, pos, n, draws)
			}
		}
	}
	if len(starts) != 14 {
		t.Fatalf("apex balls %v", starts)
	}
}

func TestPoolRackErrorKeepsTableOpen(t *testing.T) {
	var mu sync.Mutex
	fail := true
	ts := startServer(t, func(o *Options) {
		o.PoolRack = func() ([]int, error) {
			mu.Lock()
			defer mu.Unlock()
			if fail {
				return nil, errors.New("no entropy")
			}
			return poolRack()
		}
	})
	alex := lobbyWith(t, ts.wsURL, "Alex", poolHeader)
	alex.send(`{"type":"create","mode":"pool","poolOptions":{"feet":8,"cloth":"grey"}}`)
	room := alex.expect("waiting").str("roomId")
	jo := lobbyWith(t, ts.wsURL, "Jo", poolHeader)
	jo.expectSilence(20 * time.Millisecond)
	jo.send(`{"type":"join","roomId":%q}`, room)
	jo.expectError(codeBusy)
	if l := rooms(t, jo.expect("rooms")); len(l) != 1 || l[0]["roomId"] != room {
		t.Fatalf("rooms %v", l)
	}
	alex.expectSilence(50 * time.Millisecond)
	ts.waitStats(t, 2, 1)

	mu.Lock()
	fail = false
	mu.Unlock()
	jo.send(`{"type":"join","roomId":%q}`, room)
	checkRack(t, decodeRack(t, alex.expect("start").rawField("rack")))
	jo.expect("start")
}

func TestPoolJoinRace(t *testing.T) {
	for run := 0; run < 5; run++ {
		ts := startServer(t, nil)
		alex := lobbyWith(t, ts.wsURL, "Alex", poolHeader)
		alex.send(`{"type":"create","mode":"pool","poolOptions":{"feet":8,"cloth":"grey"}}`)
		room := alex.expect("waiting").str("roomId")
		guests := make([]*tclient, 6)
		for i := range guests {
			hdr := poolHeader
			if i%3 == 2 {
				hdr = nil // a legacy phone that learned the ID
			}
			guests[i] = lobbyWith(t, ts.wsURL, fmt.Sprintf("G%d", i), hdr)
		}
		for _, g := range guests {
			for len(g.msgs) > 0 {
				<-g.msgs
			}
		}
		var wg sync.WaitGroup
		for _, g := range guests {
			wg.Add(1)
			go func() {
				defer wg.Done()
				g.send(`{"type":"join","roomId":%q}`, room)
			}()
		}
		wg.Wait()
		starts := 0
		for i, g := range guests {
			m := g.expectSkipping2("start", "error")
			if m.typ() == "start" {
				starts++
				if i%3 == 2 {
					t.Fatalf("legacy guest %d joined a pool table", i)
				}
				continue
			}
			want := codeRoomFull
			if i%3 == 2 {
				want = codeForbidden
			}
			if m.str("code") != want {
				t.Fatalf("guest %d: %s", i, m)
			}
			g.expect("rooms")
		}
		if starts != 1 {
			t.Fatalf("%d guests started", starts)
		}
		if s := alex.expect("start"); s.str("mode") != "pool" {
			t.Fatalf("start %s", s)
		}
	}
}

func TestPoolPlayRules(t *testing.T) {
	ts := startServer(t, nil)
	h, g, room, _, _ := poolMatch(t, ts, poolHeader, poolHeader)

	// Snooker-only actions and off-table placements are refused without
	// touching the revision or the turn.
	for _, a := range []string{
		`{"kind":"nominate","ball":"blue"}`,
		`{"kind":"nominate","ball":null}`,
		`{"kind":"choose","play":true}`,
		`{"kind":"rerack"}`,
		`{"kind":"acceptRack","accepted":true}`,
		`{"kind":"place","x":1.0891,"y":0}`,
		`{"kind":"place","x":0,"y":-0.5303}`,
		`{"kind":"place","x":-1.241425,"y":0.606425}`, // fits a 9 ft table, not this 8 ft one
		`{"kind":"shot","angle":0,"power":0.95,"spinX":0,"spinY":0,"pocket":6}`,
	} {
		h.send(`{"type":"play","roomId":%q,"revision":0,"action":%s}`, room, a)
		e := h.expectError(codeBadMessage)
		if e.rawField("revision") != "0" {
			t.Fatalf("error %s", e)
		}
	}
	g.expectSilence(20 * time.Millisecond)

	// Break: seat 0 keeps the table after a legal pot.
	turn(t, h, g, h, room, 0, `{"kind":"shot","angle":0,"power":0.95,"spinX":0,"spinY":0}`, 0)
	// A foul passes ball in hand to seat 1, which places anywhere (no D) and
	// keeps the turn. Values are forwarded unchanged.
	turn(t, h, g, h, room, 1, `{"kind":"shot","angle":-1.5,"power":0.3,"spinX":0.25,"spinY":-0.5}`, 1)
	turn(t, h, g, g, room, 2, `{"kind":"place","x":0.23,"y":-0.18}`, 1)
	turn(t, h, g, g, room, 3, `{"kind":"place","x":-1.089025,"y":0.530225}`, 1)
	turn(t, h, g, g, room, 4, `{"kind":"shot","angle":3.0,"power":1,"spinX":0,"spinY":0}`, 0)

	// A 16-ball pool snapshot with seat 0 as the winner ends the match even
	// though seat 0 shot last; seat 1 could equally be the winner.
	h.send(`{"type":"play","roomId":%q,"revision":5,"action":{"kind":"shot","angle":0.1,"power":0.6,"spinX":0,"spinY":0}}`, room)
	id := h.expect("validate").str("actionId")
	h.send(`{"type":"accept","roomId":%q,"revision":5,"actionId":%q}`, room, id)
	h.expect("accepted")
	g.expect("accepted")
	balls := ""
	for i := 0; i < 16; i++ {
		if i > 0 {
			balls += ","
		}
		balls += fmt.Sprintf(`{"number":%d,"x":0.%d,"y":-0.1,"pocketed":%t}`, i, i, i > 0)
	}
	game := `{"frame":{"player":0},"pool":{"groups":[1,2],"open":false,"breakShot":false},"balls":[` + balls + `]}`
	h.send(`{"type":"state","roomId":%q,"revision":6,"actionId":%q,"next":1,"winner":0,"game":%s}`, room, id, game)
	s := g.expect("state")
	if s.rawField("game") != game || s.rawField("winner") != "0" || s.rawField("next") != "1" {
		t.Fatalf("state %s", s)
	}
	g.send(`{"type":"ack","roomId":%q,"revision":6,"actionId":%q}`, room, id)
	for _, c := range []*tclient{h, g} {
		e := c.expect("ended")
		if e.str("reason") != "finished" || e.rawField("winner") != "0" {
			t.Fatalf("ended %s", e)
		}
		c.expect("rooms")
	}
	ts.waitStats(t, 2, 0)

	// Another match in the same sessions, won by seat 1 this time.
	h.send(`{"type":"create","mode":"pool","poolOptions":{"feet":8,"cloth":"grey"}}`)
	room = h.expect("waiting").str("roomId")
	g.expect("rooms")
	g.send(`{"type":"join","roomId":%q}`, room)
	h.expect("start")
	g.expect("start")
	h.send(`{"type":"play","roomId":%q,"revision":0,"action":{"kind":"shot","angle":0,"power":1,"spinX":0,"spinY":0}}`, room)
	id = h.expect("validate").str("actionId")
	h.send(`{"type":"accept","roomId":%q,"revision":0,"actionId":%q}`, room, id)
	h.expect("accepted")
	g.expect("accepted")
	h.send(`{"type":"state","roomId":%q,"revision":1,"actionId":%q,"next":1,"winner":1,"game":%s}`, room, id, game)
	g.expect("state")
	g.send(`{"type":"ack","roomId":%q,"revision":1,"actionId":%q}`, room, id)
	for _, c := range []*tclient{h, g} {
		if e := c.expect("ended"); e.rawField("winner") != "1" {
			t.Fatalf("ended %s", e)
		}
	}
}

func TestPoolConcedeAndDisconnect(t *testing.T) {
	ts := startServer(t, nil)
	h, g, room, _, _ := poolMatch(t, ts, poolHeader, poolHeader)
	g.send(`{"type":"leave","roomId":%q}`, room)
	for _, c := range []*tclient{h, g} {
		e := c.expect("ended")
		if e.str("reason") != "conceded" || e.rawField("winner") != "0" {
			t.Fatalf("ended %s", e)
		}
	}
	h2, g2, _, _, _ := poolMatch(t, ts, poolHeader, poolHeader)
	h2.ws.Close()
	if e := g2.expectSkipping("ended"); e.str("reason") != "disconnect" || e.rawField("winner") != "null" {
		t.Fatalf("ended %s", e)
	}
	_ = h
}

// Pool rules v2: table options and called pockets.

func TestPoolOptionsDecoder(t *testing.T) {
	ts := startServer(t, nil)
	c := lobbyWith(t, ts.wsURL, "Alex", poolHeader)
	for _, bad := range []string{
		`{"type":"create","mode":"pool"}`,
		`{"type":"create","mode":"pool","poolOptions":null}`,
		`{"type":"create","mode":"pool","poolOptions":"8 grey"}`,
		`{"type":"create","mode":"pool","poolOptions":[8,"grey"]}`,
		`{"type":"create","mode":"pool","poolOptions":{}}`,
		`{"type":"create","mode":"pool","poolOptions":{"feet":8}}`,
		`{"type":"create","mode":"pool","poolOptions":{"cloth":"grey"}}`,
		`{"type":"create","mode":"pool","poolOptions":{"feet":8,"cloth":"grey","pockets":6}}`,
		`{"type":"create","mode":"pool","poolOptions":{"feet":8,"colour":"grey"}}`,
		`{"type":"create","mode":"pool","poolOptions":{"feet":6,"cloth":"grey"}}`,
		`{"type":"create","mode":"pool","poolOptions":{"feet":10,"cloth":"grey"}}`,
		`{"type":"create","mode":"pool","poolOptions":{"feet":-8,"cloth":"grey"}}`,
		`{"type":"create","mode":"pool","poolOptions":{"feet":8.0,"cloth":"grey"}}`,
		`{"type":"create","mode":"pool","poolOptions":{"feet":8e0,"cloth":"grey"}}`,
		`{"type":"create","mode":"pool","poolOptions":{"feet":"8","cloth":"grey"}}`,
		`{"type":"create","mode":"pool","poolOptions":{"feet":null,"cloth":"grey"}}`,
		`{"type":"create","mode":"pool","poolOptions":{"feet":8,"cloth":"Grey"}}`,
		`{"type":"create","mode":"pool","poolOptions":{"feet":8,"cloth":"gray"}}`,
		`{"type":"create","mode":"pool","poolOptions":{"feet":8,"cloth":"red"}}`,
		`{"type":"create","mode":"pool","poolOptions":{"feet":8,"cloth":""}}`,
		`{"type":"create","mode":"pool","poolOptions":{"feet":8,"cloth":null}}`,
		`{"type":"create","mode":"pool","poolOptions":{"feet":8,"cloth":2}}`,
		`{"type":"create","poolOptions":{"feet":8,"cloth":"grey"}}`,
		`{"type":"create","mode":"snooker","poolOptions":{"feet":8,"cloth":"grey"}}`,
		`{"type":"join","roomId":"r1","poolOptions":{"feet":8,"cloth":"grey"}}`,
		`{"type":"play","roomId":"r1","revision":0,"action":{"kind":"shot","angle":0,"power":1,"spinX":0,"spinY":0},"poolOptions":{"feet":8,"cloth":"grey"}}`,
		`{"type":"play","roomId":"r1","revision":0,"action":{"kind":"shot","angle":0,"power":1,"spinX":0,"spinY":0,"poolOptions":{"feet":8,"cloth":"grey"}}}`,
	} {
		c.send("%s", bad)
		c.expectError(codeBadMessage)
		c.send(`{"type":"list"}`) // resets the consecutive-error limit
		c.expect("rooms")
	}
	ts.waitStats(t, 1, 0)

	// Options are checked before support, and support is still required.
	v1 := lobbyWith(t, ts.wsURL, "Old", poolV1Header)
	v1.send(`{"type":"create","mode":"pool","poolOptions":{"feet":8,"cloth":"grey"}}`)
	v1.expectError(codeForbidden)
	ts.waitStats(t, 2, 0)
}

// poolTable starts a pool match on the given table.
func poolTable(t *testing.T, ts *testServer, feet int, cloth string) (h, g *tclient, room string, hs, gs msg) {
	t.Helper()
	opts := fmt.Sprintf(`{"feet":%d,"cloth":%q}`, feet, cloth)
	h = lobbyWith(t, ts.wsURL, "Alex", poolHeader)
	g = lobbyWith(t, ts.wsURL, "Jo", poolHeader)
	// Extra whitespace and key order do not matter; the server sends its own copy.
	h.send(`{"type":"create","mode":"pool","poolOptions":{ "cloth" : %q , "feet" : %d }}`, cloth, feet)
	room = h.expect("waiting").str("roomId")
	l := rooms(t, g.expect("rooms"))
	if len(l) != 1 {
		t.Fatalf("rooms %v", l)
	}
	b, _ := json.Marshal(l[0]["poolOptions"])
	assertSameJSON(t, string(b), opts)
	g.send(`{"type":"join","roomId":%q}`, room)
	hs, gs = h.expect("start"), g.expect("start")
	for _, s := range []msg{hs, gs} {
		if s.rawField("poolOptions") != opts {
			t.Fatalf("start %s, want poolOptions %s", s, opts)
		}
	}
	if hs.rawField("rack") != gs.rawField("rack") {
		t.Fatalf("racks differ")
	}
	return h, g, room, hs, gs
}

func TestPoolEveryTable(t *testing.T) {
	limits := map[int][2]float64{ // |x|, |y| = L/2 - r, L/4 - r
		7: {0.9620250, 0.4667250},
		8: {1.0890250, 0.5302250},
		9: {1.2414250, 0.6064250},
	}
	ts := startServer(t, nil)
	for _, feet := range []int{7, 8, 9} {
		for _, cloth := range []string{"green", "grey", "blue"} {
			h, g, room, _, _ := poolTable(t, ts, feet, cloth)
			lx, ly := limits[feet][0], limits[feet][1]
			for _, bad := range [][2]float64{{lx + 1e-4, 0}, {-lx - 1e-4, 0}, {0, ly + 1e-4}, {0, -ly - 1e-4}} {
				h.send(`{"type":"play","roomId":%q,"revision":0,"action":{"kind":"place","x":%v,"y":%v}}`, room, bad[0], bad[1])
				h.expectError(codeBadMessage)
			}
			turn(t, h, g, h, room, 0, fmt.Sprintf(`{"kind":"place","x":%v,"y":%v}`, lx, -ly), 0)
			turn(t, h, g, h, room, 1, fmt.Sprintf(`{"kind":"place","x":%v,"y":%v}`, -lx, ly), 1)
			g.send(`{"type":"leave","roomId":%q}`, room)
			h.expect("ended")
			g.expect("ended")
			h.ws.Close()
			g.ws.Close()
		}
	}
	ts.waitStats(t, 0, 0)
}

func TestPoolCalledPocket(t *testing.T) {
	ts := startServer(t, nil)
	h, g, room, _, _ := poolTable(t, ts, 9, "blue")

	for _, bad := range []string{
		`{"kind":"shot","angle":0.44,"power":0.5,"spinX":0,"spinY":0,"pocket":null}`,
		`{"kind":"shot","angle":0.44,"power":0.5,"spinX":0,"spinY":0,"pocket":6}`,
		`{"kind":"shot","angle":0.44,"power":0.5,"spinX":0,"spinY":0,"pocket":-1}`,
		`{"kind":"shot","angle":0.44,"power":0.5,"spinX":0,"spinY":0,"pocket":-0}`,
		`{"kind":"shot","angle":0.44,"power":0.5,"spinX":0,"spinY":0,"pocket":1.0}`,
		`{"kind":"shot","angle":0.44,"power":0.5,"spinX":0,"spinY":0,"pocket":0.5}`,
		`{"kind":"shot","angle":0.44,"power":0.5,"spinX":0,"spinY":0,"pocket":1e0}`,
		`{"kind":"shot","angle":0.44,"power":0.5,"spinX":0,"spinY":0,"pocket":"1"}`,
		`{"kind":"shot","angle":0.44,"power":0.5,"spinX":0,"spinY":0,"pocket":true}`,
		`{"kind":"shot","angle":0.44,"power":0.5,"spinX":0,"spinY":0,"pocket":[0]}`,
		`{"kind":"shot","angle":0.44,"power":0.5,"spinX":0,"spinY":0,"pocket":10}`,
		`{"kind":"place","x":0,"y":0,"pocket":0}`,
	} {
		h.send(`{"type":"play","roomId":%q,"revision":0,"action":%s}`, room, bad)
		if e := h.expectError(codeBadMessage); e.rawField("revision") != "0" {
			t.Fatalf("error %s", e)
		}
	}
	g.expectSilence(20 * time.Millisecond)

	// Pocket 0 survives, every pocket 0-5 is forwarded unchanged, and a shot
	// without a call still works. turn checks validate and accepted.
	turn(t, h, g, h, room, 0, `{"kind":"shot","angle":0.44,"power":0.5,"spinX":0,"spinY":0,"pocket":0}`, 0)
	for p := 1; p <= 5; p++ {
		turn(t, h, g, h, room, int64(p), fmt.Sprintf(`{"kind":"shot","angle":0.44,"power":0.5,"spinX":0,"spinY":0,"pocket":%d}`, p), 0)
	}
	turn(t, h, g, h, room, 6, `{"kind":"shot","angle":0.44,"power":0.5,"spinX":0,"spinY":0}`, 1)

	// The host rejects a shot on the eight without a call; the guest calls
	// next time and the host declares the winner (here the guest).
	g.send(`{"type":"play","roomId":%q,"revision":7,"action":{"kind":"shot","angle":1,"power":0.4,"spinX":0,"spinY":0}}`, room)
	id := h.expect("validate").str("actionId")
	h.send(`{"type":"reject","roomId":%q,"revision":7,"actionId":%q,"reason":"pocket_required"}`, room, id)
	for _, c := range []*tclient{h, g} {
		if r := c.expect("rejected"); r.str("reason") != "pocket_required" || r.num("revision") != 7 {
			t.Fatalf("rejected %s", r)
		}
	}
	g.send(`{"type":"play","roomId":%q,"revision":7,"action":{"kind":"shot","angle":1,"power":0.4,"spinX":0,"spinY":0,"pocket":0}}`, room)
	v := h.expect("validate")
	if v.rawField("action") != `{"kind":"shot","angle":1,"power":0.4,"spinX":0,"spinY":0,"pocket":0}` {
		t.Fatalf("validate %s", v)
	}
	id = v.str("actionId")
	h.send(`{"type":"accept","roomId":%q,"revision":7,"actionId":%q}`, room, id)
	for _, c := range []*tclient{h, g} {
		if a := c.expect("accepted"); a.rawField("action") != v.rawField("action") {
			t.Fatalf("accepted %s", a)
		}
	}
	game := `{"frame":{"player":1},"pool":{"rulesVersion":2,"feet":9,"cloth":"blue","calledPocket":null,"onEight":[false,true]},"balls":[]}`
	h.send(`{"type":"state","roomId":%q,"revision":8,"actionId":%q,"next":1,"winner":1,"game":%s}`, room, id, game)
	if s := g.expect("state"); s.rawField("game") != game {
		t.Fatalf("state %s", s)
	}
	g.send(`{"type":"ack","roomId":%q,"revision":8,"actionId":%q}`, room, id)
	for _, c := range []*tclient{h, g} {
		if e := c.expect("ended"); e.str("reason") != "finished" || e.rawField("winner") != "1" {
			t.Fatalf("ended %s", e)
		}
	}
}

func TestSnookerRejectsPocket(t *testing.T) {
	ts := startServer(t, nil)
	h, g, room, _ := match(t, ts)
	h.send(`{"type":"play","roomId":%q,"revision":0,"action":{"kind":"shot","angle":0,"power":0.5,"spinX":0,"spinY":0,"pocket":0}}`, room)
	if e := h.expectError(codeBadMessage); e.rawField("revision") != "0" {
		t.Fatalf("error %s", e)
	}
	turn(t, h, g, h, room, 0, `{"kind":"shot","angle":0,"power":0.5,"spinX":0,"spinY":0}`, 1)
}
