package main

import (
	"context"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/netip"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gorilla/websocket"
)

// 1. Health, handshake, version, lobby list, create, pushes, cancellation.

func TestHealth(t *testing.T) {
	ts := startServer(t, nil)
	res, err := http.Get(ts.httpURL + "/health")
	if err != nil {
		t.Fatal(err)
	}
	body, _ := io.ReadAll(res.Body)
	res.Body.Close()
	if res.StatusCode != 200 || res.Header.Get("Content-Type") != "application/json" || string(body) != `{"ok":true,"version":1}` {
		t.Fatalf("health: %d %q %s", res.StatusCode, res.Header.Get("Content-Type"), body)
	}
	for _, tc := range []struct {
		method, path string
		status       int
	}{
		{"POST", "/health", 405},
		{"GET", "/", 404},
		{"GET", "/debug/pprof/", 404},
		{"GET", "/health/x", 404},
	} {
		req, _ := http.NewRequest(tc.method, ts.httpURL+tc.path, nil)
		res, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		res.Body.Close()
		if res.StatusCode != tc.status {
			t.Errorf("%s %s: %d, want %d", tc.method, tc.path, res.StatusCode, tc.status)
		}
	}
	// A plain GET on /ws is not an upgrade.
	res, _ = http.Get(ts.httpURL + "/ws")
	res.Body.Close()
	if res.StatusCode != 400 {
		t.Errorf("GET /ws without upgrade: %d", res.StatusCode)
	}
}

func TestOriginPolicy(t *testing.T) {
	ts := startServer(t, nil)
	// Native clients send no Origin: accepted (every other test relies on it).
	lobby(t, ts.wsURL, "Native")
	for _, origin := range []string{"http://evil.example", "null", "http://" + strings.TrimPrefix(ts.httpURL, "http://")} {
		_, res, err := websocket.DefaultDialer.Dial(ts.wsURL, http.Header{"Origin": {origin}})
		if err == nil || res == nil || res.StatusCode != http.StatusForbidden {
			t.Fatalf("origin %q: err=%v res=%v, want 403", origin, err, res)
		}
	}
}

func TestHello(t *testing.T) {
	ts := startServer(t, nil)
	c := dial(t, ts.wsURL)
	c.send(`{"type":"list"}`)
	c.expectError(codeNotReady)
	c.send(`{"type":"hello","name":"Alex"}`)
	c.expectError(codeBadMessage)
	for _, name := range []string{"", "   ", repeat("x", 25), "a\nb", "a\u0000b", "‮bad", "​"} {
		c.send(`{"type":"hello","version":1,"name":%q}`, name)
		c.expectError(codeBadMessage)
	}
	c.send(`{"type":"hello","version":1,"name":"  Ålex 🎱  "}`)
	w := c.expect("welcome")
	if w.num("version") != 1 || !strings.HasPrefix(w.str("playerId"), "p") {
		t.Fatalf("welcome %s", w)
	}
	if r := c.expect("rooms"); r.rawField("rooms") != "[]" {
		t.Fatalf("empty list %s", r)
	}
	c.send(`{"type":"hello","version":1,"name":"Again"}`)
	c.expectError(codeWrongPhase)
	c.send(`{"type":"create"}`)
	c.expect("waiting")
	lobby(t, ts.wsURL, repeat("é", 24))
}

func TestHelloNameShownTrimmed(t *testing.T) {
	ts := startServer(t, nil)
	h := lobby(t, ts.wsURL, "  Alex  ")
	g := lobby(t, ts.wsURL, "Sam")
	h.send(`{"type":"create"}`)
	h.expect("waiting")
	r := g.expect("rooms")
	if !strings.Contains(r.rawField("rooms"), `"host":"Alex"`) {
		t.Fatalf("rooms %s", r)
	}
}

func TestUnsupportedVersion(t *testing.T) {
	ts := startServer(t, nil)
	for _, v := range []string{"2", "0"} {
		c := dial(t, ts.wsURL)
		c.send(`{"type":"hello","version":%s,"name":"Alex"}`, v)
		c.expectError(codeUnsupportedVersion)
		if code := c.expectClosed(); code != closeProtocol {
			t.Fatalf("close code %d", code)
		}
	}
	ts.waitStats(t, 0, 0)
}

func TestHelloTimeout(t *testing.T) {
	ts := startServer(t, func(o *Options) { o.HelloTimeout = 500 * time.Millisecond })
	silent := dial(t, ts.wsURL)
	chatty := dial(t, ts.wsURL) // sends messages, never a valid hello
	for i := 0; i < 3; i++ {
		chatty.send(`{"type":"list"}`)
		chatty.expectError(codeNotReady)
		time.Sleep(50 * time.Millisecond)
	}
	silent.expectClosed()
	chatty.expectClosed()
	ts.waitStats(t, 0, 0)
}

func TestLobbyCreateListCancel(t *testing.T) {
	ts := startServer(t, nil)
	a := lobby(t, ts.wsURL, "Alex")
	b := lobby(t, ts.wsURL, "Sam")

	a.send(`{"type":"create"}`)
	w := a.expect("waiting")
	room := w.str("roomId")
	if w.num("seat") != 0 || room == "" {
		t.Fatalf("waiting %s", w)
	}
	want := fmt.Sprintf(`[{"roomId":%q,"host":"Alex","players":1,"capacity":2}]`, room)
	if r := b.expect("rooms"); r.rawField("rooms") != want {
		t.Fatalf("pushed %s", r)
	}
	a.expectSilence(50 * time.Millisecond) // a is no longer idle
	b.send(`{"type":"list"}`)
	if r := b.expect("rooms"); r.rawField("rooms") != want {
		t.Fatalf("listed %s", r)
	}

	a.send(`{"type":"create"}`)
	a.expectError(codeAlreadyInRoom)
	a.send(`{"type":"join","roomId":%q}`, room)
	a.expectError(codeAlreadyInRoom)

	// Newest first.
	b.send(`{"type":"create"}`)
	room2 := b.expect("waiting").str("roomId")
	c := lobby(t, ts.wsURL, "Kim")
	c.send(`{"type":"list"}`)
	r := c.expect("rooms").rawField("rooms")
	if strings.Index(r, room2) > strings.Index(r, room) {
		t.Fatalf("not newest first: %s", r)
	}

	// Cancel.
	a.send(`{"type":"leave","roomId":%q}`, room)
	if l := a.expect("left"); l.str("roomId") != room {
		t.Fatalf("left %s", l)
	}
	if r := a.expect("rooms").rawField("rooms"); strings.Contains(r, room) {
		t.Fatalf("cancelled room still listed: %s", r)
	}
	if r := c.expect("rooms").rawField("rooms"); strings.Contains(r, room) || !strings.Contains(r, room2) {
		t.Fatalf("push after cancel: %s", r)
	}
	a.send(`{"type":"join","roomId":%q}`, room)
	a.expectError(codeRoomNotFound)
	a.expect("rooms")
	a.send(`{"type":"leave","roomId":%q}`, room)
	a.expectError(codeNotInRoom)
	ts.waitStats(t, 3, 1)
}

func TestDroppedWaitingHost(t *testing.T) {
	ts := startServer(t, nil)
	a := lobby(t, ts.wsURL, "Alex")
	b := lobby(t, ts.wsURL, "Sam")
	a.send(`{"type":"create"}`)
	a.expect("waiting")
	b.expect("rooms")
	a.ws.Close()
	if r := b.expect("rooms"); r.rawField("rooms") != "[]" {
		t.Fatalf("ghost room: %s", r)
	}
	ts.waitStats(t, 1, 0)
}

// 2. Join race and room isolation.

func TestJoinRace(t *testing.T) {
	ts := startServer(t, nil)
	for i := 0; i < 10; i++ {
		host := lobby(t, ts.wsURL, "Host")
		g1 := lobby(t, ts.wsURL, "One")
		g2 := lobby(t, ts.wsURL, "Two")
		host.send(`{"type":"create"}`)
		room := host.expect("waiting").str("roomId")
		g1.expect("rooms")
		g2.expect("rooms")
		var wg sync.WaitGroup
		for _, g := range []*tclient{g1, g2} {
			wg.Add(1)
			go func(g *tclient) {
				defer wg.Done()
				g.ws.WriteMessage(websocket.TextMessage, []byte(fmt.Sprintf(`{"type":"join","roomId":%q}`, room)))
			}(g)
		}
		wg.Wait()
		host.expect("start")
		r1 := g1.expectSkipping2("start", "error")
		r2 := g2.expectSkipping2("start", "error")
		winner, loser := g1, g2
		if r1.typ() == "error" {
			winner, loser = g2, g1
			r1, r2 = r2, r1
		}
		if r1.typ() != "start" || r2.typ() != "error" || r2.str("code") != codeRoomFull {
			t.Fatalf("race: %s / %s", r1, r2)
		}
		if r := loser.expect("rooms"); strings.Contains(r.rawField("rooms"), room) {
			t.Fatalf("full room still listed: %s", r)
		}
		// The loser is still a lobby client.
		loser.send(`{"type":"create"}`)
		loser.expect("waiting")
		_ = winner
		host.ws.Close()
		g1.ws.Close()
		g2.ws.Close()
		ts.waitStats(t, 0, 0)
	}
}

// expectSkipping2 returns the first message of either type, skipping lobby pushes.
func (c *tclient) expectSkipping2(a, b string) msg {
	c.t.Helper()
	for {
		m := c.next()
		if m.typ() == a || m.typ() == b {
			return m
		}
		if m.typ() != "rooms" {
			c.t.Fatalf("got %s, want %q or %q", m, a, b)
		}
	}
}

func TestRoomIsolation(t *testing.T) {
	ts := startServer(t, nil)
	h1, g1, r1, _ := match(t, ts)
	h2, g2, r2, _ := match(t, ts)
	if r1 == r2 {
		t.Fatal("same room id")
	}
	turn(t, h1, g1, h1, r1, 0, `{"kind":"place","x":-1.198,"y":0.145}`, 0)
	h2.expectSilence(50 * time.Millisecond)
	g2.expectSilence(0)
	// Cross-room messages are refused.
	h1.send(`{"type":"play","roomId":%q,"revision":0,"action":{"kind":"rerack"}}`, r2)
	if e := h1.expectError(codeForbidden); e.str("roomId") != r2 {
		t.Fatalf("error %s", e)
	}
	g1.send(`{"type":"join","roomId":%q}`, r2)
	g1.expectError(codeAlreadyInRoom)
	g1.send(`{"type":"leave","roomId":%q}`, r2)
	g1.expectError(codeForbidden)
	h2.expectSilence(50 * time.Millisecond)
	turn(t, h2, g2, h2, r2, 0, `{"kind":"place","x":-1.2,"y":0}`, 1)
	// Room-full join from the lobby.
	k := lobby(t, ts.wsURL, "Kim")
	k.send(`{"type":"join","roomId":%q}`, r1)
	k.expectError(codeRoomFull)
	k.expect("rooms")
}

// 3. Opening draw.

func TestStarterBothChoices(t *testing.T) {
	for _, want := range []int{0, 1} {
		t.Run(fmt.Sprint("starter", want), func(t *testing.T) {
			ts := startServer(t, func(o *Options) { o.Draw = func() int { return want } })
			h, g, room, starter := match(t, ts)
			if starter != want {
				t.Fatalf("starter %d", starter)
			}
			other := 1 - want
			players := []*tclient{h, g}
			// Only the starter may play first.
			players[other].send(`{"type":"play","roomId":%q,"revision":0,"action":{"kind":"place","x":-1.2,"y":0}}`, room)
			players[other].expectError(codeNotYourTurn)
			turn(t, h, g, players[want], room, 0, `{"kind":"place","x":-1.2,"y":0}`, want)
		})
	}
}

func TestDefaultDrawUsesBothSeats(t *testing.T) {
	seen := [2]int{}
	for i := 0; i < 2000; i++ {
		seen[randomSeat()]++
	}
	if seen[0] < 850 || seen[1] < 850 {
		t.Fatalf("draw looks biased: %v", seen)
	}
}

// 4. Full play cycles, all six action types, refusals and bad timing.

func TestMatchFlowAllActions(t *testing.T) {
	ts := startServer(t, func(o *Options) { o.Draw = func() int { return 1 } })
	h, g, room, _ := match(t, ts)
	// Guest breaks: place, then a pot keeps the guest at the table.
	turn(t, h, g, g, room, 0, `{"kind":"place","x":-1.198,"y":0.145}`, 1)
	turn(t, h, g, g, room, 1, `{"kind":"shot","angle":0.42,"power":0.72,"spinX":-0.2,"spinY":0.6}`, 1)
	// A miss hands the table to the host.
	turn(t, h, g, g, room, 2, `{"kind":"shot","angle":-3.1,"power":1,"spinX":0,"spinY":0}`, 0)
	// Host nominates (host plays go through validate too) and clears it.
	turn(t, h, g, h, room, 3, `{"kind":"nominate","ball":"blue"}`, 0)
	turn(t, h, g, h, room, 4, `{"kind":"nominate","ball":null}`, 0)
	// A host foul: the guest answers the foul decision.
	turn(t, h, g, h, room, 5, `{"kind":"shot","angle":1,"power":0.3,"spinX":0.6,"spinY":-0.8}`, 1)
	turn(t, h, g, g, room, 6, `{"kind":"choose","play":false}`, 0)
	turn(t, h, g, h, room, 7, `{"kind":"choose","play":true}`, 0)
	// Re-rack offer and answer; revisions keep increasing in the same room.
	turn(t, h, g, h, room, 8, `{"kind":"rerack"}`, 1)
	turn(t, h, g, g, room, 9, `{"kind":"acceptRack","accepted":false}`, 0)
	turn(t, h, g, h, room, 10, `{"kind":"rerack"}`, 1)
	turn(t, h, g, g, room, 11, `{"kind":"acceptRack","accepted":true}`, 1)
	turn(t, h, g, g, room, 12, `{"kind":"place","x":-1.1,"y":-0.1}`, 1)
	ts.waitStats(t, 2, 1)
}

func TestRejectThenRetry(t *testing.T) {
	ts := startServer(t, func(o *Options) { o.Draw = func() int { return 1 } })
	h, g, room, _ := match(t, ts)
	g.send(`{"type":"play","roomId":%q,"revision":0,"action":{"kind":"place","x":0,"y":0}}`, room)
	id1 := h.expect("validate").str("actionId")
	h.send(`{"type":"reject","roomId":%q,"revision":0,"actionId":%q}`, room, id1)
	for _, c := range []*tclient{h, g} {
		r := c.expect("rejected")
		if r.num("revision") != 0 || r.str("actionId") != id1 || r.str("reason") != "illegal_play" {
			t.Fatalf("rejected %s", r)
		}
	}
	// Retry at the same revision gets a fresh action id.
	g.send(`{"type":"play","roomId":%q,"revision":0,"action":{"kind":"place","x":0.5,"y":0}}`, room)
	id2 := h.expect("validate").str("actionId")
	if id2 == id1 {
		t.Fatal("action id reused")
	}
	h.send(`{"type":"reject","roomId":%q,"revision":0,"actionId":%q,"reason":"ball_overlap"}`, room, id2)
	if r := g.expect("rejected"); r.str("reason") != "ball_overlap" {
		t.Fatalf("rejected %s", r)
	}
	h.expect("rejected")
	h.send(`{"type":"reject","roomId":%q,"revision":0,"actionId":%q,"reason":"Not OK!"}`, room, id2)
	h.expectError(codeBadMessage)
	// Late accept of the rejected action is refused and changes nothing.
	h.send(`{"type":"accept","roomId":%q,"revision":0,"actionId":%q}`, room, id1)
	h.expectError(codeWrongPhase)
	id := turn(t, h, g, g, room, 0, `{"kind":"place","x":-1.198,"y":0.145}`, 1)
	if id == id1 || id == id2 {
		t.Fatal("action id reused")
	}
}

func TestStaleDuplicateAndForged(t *testing.T) {
	ts := startServer(t, func(o *Options) { o.Draw = func() int { return 1 } })
	h, g, room, _ := match(t, ts)
	play := func(c *tclient, rev int) {
		c.send(`{"type":"play","roomId":%q,"revision":%d,"action":{"kind":"rerack"}}`, room, rev)
	}
	accept := func(rev int, id string) {
		h.send(`{"type":"accept","roomId":%q,"revision":%d,"actionId":%q}`, room, rev, id)
	}
	state := func(c *tclient, rev int, id string) {
		c.send(`{"type":"state","roomId":%q,"revision":%d,"actionId":%q,"next":1,"winner":null,"game":{"a":1}}`, room, rev, id)
	}
	ack := func(c *tclient, rev int, id string) {
		c.send(`{"type":"ack","roomId":%q,"revision":%d,"actionId":%q}`, room, rev, id)
	}

	play(h, 0)
	if e := h.expectError(codeNotYourTurn); e.num("revision") != 0 || e.str("roomId") != room {
		t.Fatalf("error context %s", e)
	}
	play(g, 5)
	g.expectError(codeStaleRevision)
	accept(0, "a-nothing")
	h.expectError(codeWrongPhase)
	ack(g, 1, "a-nothing")
	g.expectError(codeWrongPhase)

	play(g, 0)
	id := h.expect("validate").str("actionId")
	play(g, 0) // duplicate play while pending
	g.expectError(codeBusy)
	state(h, 1, id) // state before accept
	h.expectError(codeWrongPhase)
	g.send(`{"type":"accept","roomId":%q,"revision":0,"actionId":%q}`, room, id) // guest cannot accept
	g.expectError(codeForbidden)
	accept(0, "a-other")
	h.expectError(codeStaleRevision)
	accept(1, id)
	h.expectError(codeStaleRevision)
	accept(0, id)
	h.expect("accepted")
	g.expect("accepted")
	accept(0, id) // duplicate accept
	h.expectError(codeWrongPhase)
	state(g, 1, id) // forged state from the guest
	g.expectError(codeForbidden)
	state(h, 0, id) // state at the base revision
	h.expectError(codeStaleRevision)
	state(h, 1, "a-other")
	h.expectError(codeStaleRevision)
	ack(g, 1, id) // ack before state
	g.expectError(codeWrongPhase)
	state(h, 1, id)
	g.expect("state")
	h.expectSilence(30 * time.Millisecond) // the host does not get its own state back
	state(h, 1, id)                        // duplicate state
	h.expectError(codeWrongPhase)
	play(g, 1) // early next shot before the acknowledgement
	g.expectError(codeBusy)
	play(g, 0)
	g.expectError(codeBusy)
	ack(h, 1, id) // host cannot acknowledge
	h.expectError(codeForbidden)
	ack(g, 0, id)
	g.expectError(codeStaleRevision)
	ack(g, 1, id)
	h.expect("ready")
	g.expect("ready")
	ack(g, 1, id) // duplicate ack
	g.expectError(codeWrongPhase)
	play(g, 0) // stale after commit
	g.expectError(codeStaleRevision)
	// Errors consumed nothing: the guest still plays at revision 1.
	turn(t, h, g, g, room, 1, `{"kind":"acceptRack","accepted":true}`, 0)
}

func TestMalformedMessages(t *testing.T) {
	ts := startServer(t, func(o *Options) { o.Draw = func() int { return 0 } })
	h, g, room, _ := match(t, ts)
	bad := []string{
		`not json`,
		`[]`,
		`"list"`,
		`null`,
		`{"type":"list"}{"type":"list"}`,
		`{"type":"list"} x`,
		`{"type":"list"`,
		`{}`,
		`{"type":7}`,
		`{"type":"fly"}`,
		`{"type":"list","extra":1}`,
		`{"type":"join"}`,
		`{"type":"join","roomId":""}`,
		`{"type":"join","roomId":5}`,
		`{"type":"play","roomId":"R","revision":0}`,
		`{"type":"play","roomId":"R","revision":-1,"action":{"kind":"rerack"}}`,
		`{"type":"play","roomId":"R","revision":1.5,"action":{"kind":"rerack"}}`,
		`{"type":"play","roomId":"R","revision":"0","action":{"kind":"rerack"}}`,
		`{"type":"play","roomId":"R","revision":0,"action":"{\"kind\":\"rerack\"}"}`,
		`{"type":"play","roomId":"R","revision":0,"action":{"kind":"jump"}}`,
		`{"type":"play","roomId":"R","revision":0,"action":{"kind":"rerack","x":1}}`,
		`{"type":"play","roomId":"R","revision":0,"action":{"kind":"shot","angle":0,"power":0,"spinX":0,"spinY":0}}`,
		`{"type":"play","roomId":"R","revision":0,"action":{"kind":"shot","angle":0,"power":1.01,"spinX":0,"spinY":0}}`,
		`{"type":"play","roomId":"R","revision":0,"action":{"kind":"shot","angle":0,"power":0.5,"spinX":0.8,"spinY":0.7}}`,
		`{"type":"play","roomId":"R","revision":0,"action":{"kind":"shot","angle":1e999,"power":0.5,"spinX":0,"spinY":0}}`,
		`{"type":"play","roomId":"R","revision":0,"action":{"kind":"shot","angle":0,"power":0.5,"spinX":0}}`,
		`{"type":"play","roomId":"R","revision":0,"action":{"kind":"shot","angle":null,"power":0.5,"spinX":0,"spinY":0}}`,
		`{"type":"play","roomId":"R","revision":0,"action":{"kind":"place","x":"1","y":0}}`,
		`{"type":"play","roomId":"R","revision":0,"action":{"kind":"nominate"}}`,
		`{"type":"play","roomId":"R","revision":0,"action":{"kind":"nominate","ball":"red"}}`,
		`{"type":"play","roomId":"R","revision":0,"action":{"kind":"choose","play":1}}`,
		`{"type":"play","roomId":"R","revision":0,"action":{"kind":"choose","play":"true"}}`,
		`{"type":"play","roomId":"R","revision":0,"action":{"kind":"acceptRack"}}`,
		`{"type":"state","roomId":"R","revision":1,"actionId":"a","next":2,"winner":null,"game":{"a":1}}`,
		`{"type":"state","roomId":"R","revision":1,"actionId":"a","next":0,"game":{"a":1}}`,
		`{"type":"state","roomId":"R","revision":1,"actionId":"a","next":0,"winner":2,"game":{"a":1}}`,
		`{"type":"state","roomId":"R","revision":1,"actionId":"a","next":0,"winner":null,"game":{}}`,
		`{"type":"state","roomId":"R","revision":1,"actionId":"a","next":0,"winner":null,"game":[1]}`,
		`{"type":"state","roomId":"R","revision":1,"actionId":"a","next":0,"winner":null,"game":"{\"a\":1}"}`,
	}
	for i, b := range bad {
		b = strings.ReplaceAll(b, `"R"`, fmt.Sprintf("%q", room))
		h.send("%s", b)
		e := h.expectError(codeBadMessage)
		if strings.Contains(b, room) && e.str("roomId") != room {
			t.Errorf("case %d: no roomId in %s", i, e)
		}
		if i%15 == 14 {
			h.send(`{"type":"list"}`) // resets the abuse counter
			h.expect("rooms")
		}
	}
	// The socket is still usable and nothing moved.
	turn(t, h, g, h, room, 0, `{"kind":"place","x":-1.198,"y":0.145}`, 0)
}

// 5. Snapshots, delays, endings, socket loss, heartbeat and timeouts.

func TestOpaqueSnapshotIntact(t *testing.T) {
	ts := startServer(t, nil)
	h, g, room, _ := match(t, ts)
	h.send(`{"type":"play","roomId":%q,"revision":0,"action":{"kind":"place","x":-1.198,"y":0.145}}`, room)
	id := h.expect("validate").str("actionId")
	h.send(`{"type":"accept","roomId":%q,"revision":0,"actionId":%q}`, room, id)
	h.expect("accepted")
	g.expect("accepted")
	balls := make([]string, 22)
	for i := range balls {
		balls[i] = fmt.Sprintf(`{"id":%d, "x":%.17g ,"pocketed":%v}`, i, 0.1*float64(i)+1e-17, i%3 == 0)
	}
	// Odd whitespace, key order, HTML characters, escapes, big and precise
	// numbers must all survive byte for byte.
	game := `{ "frame" : {"player":0,"points":[0, 147]}, "z":1,"a":"<b>&amp;</b> é é \"q\"", "n":12345678901234567890123,
	"f":0.10000000000000000555, "balls":[` + strings.Join(balls, ",") + `], "pad":"` + repeat("x", 40000) + `"}`
	h.send(`{"type":"state","roomId":%q,"revision":1,"actionId":%q,"next":0,"winner":null,"game":%s}`, room, id, game)
	s := g.expect("state")
	if s.rawField("game") != game {
		t.Fatal("snapshot was altered")
	}
}

func TestDelayedGuest(t *testing.T) {
	ts := startServer(t, func(o *Options) { o.AckTimeout = 2 * time.Second })
	h, g, room, _ := match(t, ts)
	h.send(`{"type":"play","roomId":%q,"revision":0,"action":{"kind":"shot","angle":0,"power":1,"spinX":0,"spinY":0}}`, room)
	id := h.expect("validate").str("actionId")
	h.send(`{"type":"accept","roomId":%q,"revision":0,"actionId":%q}`, room, id)
	h.expect("accepted")
	g.expect("accepted")
	h.send(`{"type":"state","roomId":%q,"revision":1,"actionId":%q,"next":0,"winner":null,"game":{"a":1}}`, room, id)
	g.expect("state")
	// The guest is still animating. The host must not move on.
	time.Sleep(300 * time.Millisecond)
	h.send(`{"type":"play","roomId":%q,"revision":1,"action":{"kind":"rerack"}}`, room)
	h.expectError(codeBusy)
	h.expectSilence(200 * time.Millisecond)
	g.send(`{"type":"ack","roomId":%q,"revision":1,"actionId":%q}`, room, id)
	h.expect("ready")
	g.expect("ready")
	turn(t, h, g, h, room, 1, `{"kind":"rerack"}`, 1)
}

func TestWinningSnapshotForSeat0(t *testing.T) {
	ts := startServer(t, nil)
	h, g, room, _ := match(t, ts)
	h.send(`{"type":"play","roomId":%q,"revision":0,"action":{"kind":"shot","angle":0,"power":1,"spinX":0,"spinY":0}}`, room)
	id := h.expect("validate").str("actionId")
	h.send(`{"type":"accept","roomId":%q,"revision":0,"actionId":%q}`, room, id)
	h.expect("accepted")
	g.expect("accepted")
	h.send(`{"type":"state","roomId":%q,"revision":1,"actionId":%q,"next":0,"winner":0,"game":{"final":true}}`, room, id)
	if s := g.expect("state"); s.rawField("winner") != "0" {
		t.Fatalf("state %s", s)
	}
	g.send(`{"type":"ack","roomId":%q,"revision":1,"actionId":%q}`, room, id)
	for _, c := range []*tclient{h, g} {
		e := c.expect("ended") // no ready before ended
		if e.str("reason") != "finished" || e.rawField("winner") != "0" || e.str("roomId") != room {
			t.Fatalf("ended %s", e)
		}
		c.expect("rooms")
	}
	ts.waitStats(t, 2, 0)
	// The room is gone for good; both are back in the lobby on the same socket.
	g.send(`{"type":"join","roomId":%q}`, room)
	g.expectError(codeRoomNotFound)
	g.expect("rooms")
	h.send(`{"type":"ack","roomId":%q,"revision":1,"actionId":%q}`, room, id)
	h.expectError(codeNotInRoom)
	h.send(`{"type":"create"}`)
	room2 := h.expect("waiting").str("roomId")
	if room2 == room {
		t.Fatal("room reopened")
	}
	g.expect("rooms")
	g.send(`{"type":"join","roomId":%q}`, room2)
	h.expect("start")
	g.expect("start")
	h.expectSilence(50 * time.Millisecond)
	g.expectSilence(0)
}

func TestConcession(t *testing.T) {
	ts := startServer(t, nil) // host (seat 0) to play
	h, g, room, _ := match(t, ts)
	g.send(`{"type":"leave","roomId":%q}`, room) // guest concedes on the host's turn
	for _, c := range []*tclient{h, g} {
		e := c.expect("ended")
		if e.str("reason") != "conceded" || e.rawField("winner") != "0" {
			t.Fatalf("ended %s", e)
		}
		c.expect("rooms")
		c.expectSilence(30 * time.Millisecond) // exactly one terminal event
	}
	ts.waitStats(t, 2, 0)

	// The host can concede too, even with an action pending.
	h2, g2, room2, _ := match(t, ts)
	h2.send(`{"type":"play","roomId":%q,"revision":0,"action":{"kind":"rerack"}}`, room2)
	h2.expect("validate")
	h2.send(`{"type":"leave","roomId":%q}`, room2)
	for _, c := range []*tclient{h2, g2} {
		if e := c.expect("ended"); e.str("reason") != "conceded" || e.rawField("winner") != "1" {
			t.Fatalf("ended %s", e)
		}
	}
	ts.waitStats(t, 4, 0)
}

func TestSocketLoss(t *testing.T) {
	for _, who := range []string{"guest", "host"} {
		t.Run(who, func(t *testing.T) {
			ts := startServer(t, nil)
			h, g, room, _ := match(t, ts)
			gone, survivor := g, h
			if who == "host" {
				gone, survivor = h, g
			}
			gone.ws.Close()
			e := survivor.expect("ended")
			if e.str("reason") != "disconnect" || e.rawField("winner") != "null" || e.str("roomId") != room {
				t.Fatalf("ended %s", e)
			}
			survivor.expect("rooms")
			survivor.expectSilence(50 * time.Millisecond)
			ts.waitStats(t, 1, 0)
		})
	}
}

func TestHeartbeatExpiry(t *testing.T) {
	ts := startServer(t, func(o *Options) {
		o.PingInterval = 50 * time.Millisecond
		o.PongWait = 300 * time.Millisecond
	})
	h, g, room, _ := match(t, ts)
	// Healthy sockets survive many heartbeats while nobody plays.
	time.Sleep(700 * time.Millisecond)
	if !h.isOpen() || !g.isOpen() {
		t.Fatal("healthy socket closed")
	}
	g.mutePong.Store(true)
	start := time.Now()
	e := h.expect("ended")
	if e.str("reason") != "disconnect" || e.rawField("winner") != "null" || e.str("roomId") != room {
		t.Fatalf("ended %s", e)
	}
	if time.Since(start) > 2*time.Second {
		t.Fatal("heartbeat expiry too slow")
	}
	g.expectClosed()
	ts.waitStats(t, 1, 0)
}

func TestPendingTimeouts(t *testing.T) {
	short := func(o *Options) {
		o.ValidateTimeout = 150 * time.Millisecond
		o.SettleTimeout = 150 * time.Millisecond
		o.AckTimeout = 150 * time.Millisecond
	}
	cases := []struct {
		name  string
		steps int // 0: no accept, 1: no state, 2: no ack
	}{{"validate", 0}, {"settle", 1}, {"ack", 2}}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			ts := startServer(t, short)
			h, g, room, _ := match(t, ts)
			// Aiming has no timer: idle longer than every action timeout.
			time.Sleep(400 * time.Millisecond)
			h.expectSilence(0)
			h.send(`{"type":"play","roomId":%q,"revision":0,"action":{"kind":"rerack"}}`, room)
			id := h.expect("validate").str("actionId")
			if tc.steps >= 1 {
				h.send(`{"type":"accept","roomId":%q,"revision":0,"actionId":%q}`, room, id)
				h.expect("accepted")
				g.expect("accepted")
			}
			if tc.steps >= 2 {
				h.send(`{"type":"state","roomId":%q,"revision":1,"actionId":%q,"next":1,"winner":null,"game":{"a":1}}`, room, id)
				g.expect("state")
			}
			for _, c := range []*tclient{h, g} {
				e := c.expect("ended")
				if e.str("reason") != "timeout" || e.rawField("winner") != "null" {
					t.Fatalf("ended %s", e)
				}
				c.expect("rooms")
			}
			ts.waitStats(t, 2, 0)
			// A late reply is refused.
			g.send(`{"type":"ack","roomId":%q,"revision":1,"actionId":%q}`, room, id)
			g.expectError(codeNotInRoom)
		})
	}
}

func TestTimerResetsBetweenPhases(t *testing.T) {
	ts := startServer(t, func(o *Options) {
		o.ValidateTimeout = 300 * time.Millisecond
		o.SettleTimeout = 300 * time.Millisecond
		o.AckTimeout = 300 * time.Millisecond
	})
	h, g, room, _ := match(t, ts)
	h.send(`{"type":"play","roomId":%q,"revision":0,"action":{"kind":"rerack"}}`, room)
	id := h.expect("validate").str("actionId")
	time.Sleep(200 * time.Millisecond)
	h.send(`{"type":"accept","roomId":%q,"revision":0,"actionId":%q}`, room, id)
	h.expect("accepted")
	g.expect("accepted")
	time.Sleep(200 * time.Millisecond)
	h.send(`{"type":"state","roomId":%q,"revision":1,"actionId":%q,"next":1,"winner":null,"game":{"a":1}}`, room, id)
	g.expect("state")
	time.Sleep(200 * time.Millisecond)
	g.send(`{"type":"ack","roomId":%q,"revision":1,"actionId":%q}`, room, id)
	h.expect("ready")
	g.expect("ready")
	time.Sleep(400 * time.Millisecond) // no stale timer fires after commit
	h.expectSilence(0)
	ts.waitStats(t, 2, 1)
}

// 6. LAN interface (skipped when this machine has no single private IPv4).

func TestServesOnLANAddress(t *testing.T) {
	cands := lanCandidates()
	if len(cands) == 0 {
		t.Skip("no private LAN IPv4 on this machine")
	}
	ts := startServerOn(t, cands[0].Addr.String()+":0", nil)
	res, err := http.Get(ts.httpURL + "/health")
	if err != nil {
		t.Fatal(err)
	}
	res.Body.Close()
	h, g, room, _ := match(t, ts)
	turn(t, h, g, h, room, 0, `{"kind":"place","x":-1.198,"y":0.145}`, 1)
	t.Logf("served a match on %s", ts.wsURL)
}

func TestChooseAddr(t *testing.T) {
	lan := []lanIface{{"en0", netip.MustParseAddr("192.168.1.42")}}
	two := append(lan, lanIface{"en1", netip.MustParseAddr("10.0.0.7")})
	ok := []struct {
		flag  string
		cands []lanIface
		want  string
	}{
		{"", lan, "192.168.1.42:8080"},
		{"192.168.1.42:9000", two, "192.168.1.42:9000"},
		{"127.0.0.1:8080", nil, "127.0.0.1:8080"},
		{"172.16.5.5:8080", nil, "172.16.5.5:8080"},
	}
	for _, tc := range ok {
		got, err := chooseAddr(tc.flag, tc.cands)
		if err != nil || got.String() != tc.want {
			t.Errorf("chooseAddr(%q) = %v, %v; want %s", tc.flag, got, err, tc.want)
		}
	}
	for _, flag := range []string{"0.0.0.0:8080", ":8080", "8.8.8.8:8080", "localhost:8080", "[::1]:8080", "192.168.1.42"} {
		if _, err := chooseAddr(flag, lan); err == nil {
			t.Errorf("chooseAddr(%q) accepted", flag)
		}
	}
	if _, err := chooseAddr("", nil); err == nil {
		t.Error("no candidates accepted")
	}
	_, err := chooseAddr("", two)
	if err == nil || !strings.Contains(err.Error(), "-addr 192.168.1.42:8080") || !strings.Contains(err.Error(), "-addr 10.0.0.7:8080") {
		t.Errorf("several candidates: %v", err)
	}
}

func TestNoExternalServices(t *testing.T) {
	// The server only listens. Its code has no outbound dialer, resolver or
	// HTTP client; this guards against one creeping in.
	for _, f := range []string{"main.go", "server.go", "hub.go", "protocol.go", "transport.go"} {
		b, err := readFile(f)
		if err != nil {
			t.Fatal(err)
		}
		for _, banned := range []string{"net.Dial", "http.Get", "http.Post", "http.Client", "LookupHost", "LookupIP", "Dialer"} {
			if strings.Contains(b, banned) {
				t.Errorf("%s uses %s", f, banned)
			}
		}
	}
}

// 7. Transport limits and abuse.

func TestFragmentedJSON(t *testing.T) {
	ts := startServer(t, nil)
	var writes atomic.Int64
	d := websocket.Dialer{
		HandshakeTimeout: waitFor,
		WriteBufferSize:  64, // gorilla splits longer messages into continuation frames
		NetDial: func(network, addr string) (net.Conn, error) {
			c, err := net.Dial(network, addr)
			return &countingConn{Conn: c, n: &writes}, err
		},
	}
	c, err := tryDial(t, ts.wsURL, nil, d)
	if err != nil {
		t.Fatal(err)
	}
	before := writes.Load()
	c.send(`{"type":"hello",%s"version":1,%s"name":"Fragmented"}`, repeat(" ", 300), repeat("\n", 300))
	if n := writes.Load() - before; n < 5 {
		t.Fatalf("message went out in %d writes; expected fragments", n)
	}
	c.expect("welcome")
	c.expect("rooms")
	// Fragmented oversized message, about 200 KiB in 64-byte frames.
	w, err := c.ws.NextWriter(websocket.TextMessage)
	if err != nil {
		t.Fatal(err)
	}
	w.Write([]byte(`{"type":"list","pad":"`))
	for i := 0; i < 200 && err == nil; i++ {
		_, err = w.Write([]byte(repeat("x", 1024)))
	}
	w.Close()
	if code := c.expectClosed(); code != closeTooBig && code != -1 {
		t.Fatalf("close code %d", code)
	}
	ts.waitStats(t, 0, 0)
}

type countingConn struct {
	net.Conn
	n *atomic.Int64
}

func (c *countingConn) Write(b []byte) (int, error) {
	c.n.Add(1)
	return c.Conn.Write(b)
}

func TestMessageSizeLimit(t *testing.T) {
	ts := startServer(t, nil)
	// Exactly 64 KiB is allowed.
	c := lobby(t, ts.wsURL, "Big")
	c.send(`{"type":"list"%s}`, repeat(" ", 64<<10-len(`{"type":"list"}`)))
	c.expect("rooms")
	// One byte more closes the socket with 1009.
	c.send(`{"type":"list"%s}`, repeat(" ", 64<<10-len(`{"type":"list"}`)+1))
	if code := c.expectClosed(); code != closeTooBig {
		t.Fatalf("close code %d", code)
	}
	ts.waitStats(t, 0, 0)
}

func TestInvalidTextAndBinary(t *testing.T) {
	ts := startServer(t, nil)
	cases := []struct {
		name string
		mt   int
		data []byte
		code int
	}{
		{"invalid UTF-8", websocket.TextMessage, []byte("{\"type\":\"hello\",\"version\":1,\"name\":\"\xff\xfe\"}"), closeInvalidData},
		{"binary", websocket.BinaryMessage, []byte(`{"type":"list"}`), closeUnsupported},
	}
	for _, tc := range cases {
		c := lobby(t, ts.wsURL, "X")
		c.ws.WriteMessage(tc.mt, tc.data)
		if code := c.expectClosed(); code != tc.code {
			t.Errorf("%s: close code %d, want %d", tc.name, code, tc.code)
		}
	}
	ts.waitStats(t, 0, 0)
}

func TestFloodDisconnects(t *testing.T) {
	ts := startServer(t, func(o *Options) { o.RatePerSec, o.Burst = 20, 40 }) // production limits
	h, g, room, _ := match(t, ts)
	f := lobby(t, ts.wsURL, "Flood")
	for i := 0; i < 300; i++ {
		if f.ws.WriteMessage(websocket.TextMessage, []byte(`{"type":"list"}`)) != nil {
			break
		}
	}
	if code := f.expectClosed(); code != closePolicy && code != -1 {
		t.Fatalf("close code %d", code)
	}
	turn(t, h, g, h, room, 0, `{"kind":"rerack"}`, 1)
	ts.waitStats(t, 2, 1)
}

func TestRepeatedErrorsDisconnect(t *testing.T) {
	ts := startServer(t, nil)
	c := lobby(t, ts.wsURL, "Err")
	for i := 0; i < 19; i++ {
		c.send(`{"type":"fly"}`)
		c.expectError(codeBadMessage)
	}
	c.send(`{"type":"list"}`) // one good message resets the count
	c.expect("rooms")
	for i := 0; i < 20; i++ {
		c.send(`{"type":"fly"}`)
		c.expectError(codeBadMessage)
	}
	if code := c.expectClosed(); code != closePolicy {
		t.Fatalf("close code %d", code)
	}
}

func TestSlowReaderIsDropped(t *testing.T) {
	ts := startServer(t, func(o *Options) {
		o.OutQueue = 8
		o.WriteTimeout = 300 * time.Millisecond
		o.RatePerSec = 1000
		o.Burst = 1000
	})
	h, g, room, _ := match(t, ts)

	// A lobby client with a tiny receive buffer that stops reading.
	d := websocket.Dialer{HandshakeTimeout: waitFor, NetDial: func(network, addr string) (net.Conn, error) {
		c, err := net.Dial(network, addr)
		if err == nil {
			c.(*net.TCPConn).SetReadBuffer(2048)
		}
		return c, err
	}}
	slow, _, err := d.Dial(ts.wsURL, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer slow.Close()
	slow.WriteMessage(websocket.TextMessage, []byte(`{"type":"hello","version":1,"name":"Slow"}`))
	slow.ReadMessage()
	slow.ReadMessage()

	// 20 waiting rooms make every lobby push about 2 KB.
	for i := 0; i < 20; i++ {
		c := lobby(t, ts.wsURL, fmt.Sprintf("Host %02d %s", i, repeat("x", 14)))
		c.send(`{"type":"create"}`)
		c.expectSkipping("waiting")
	}
	churn := lobby(t, ts.wsURL, "Churn")
	var memBefore runtime.MemStats
	runtime.GC()
	runtime.ReadMemStats(&memBefore)
	dropped := false
	for i := 0; i < 3000 && !dropped; i++ {
		churn.send(`{"type":"create"}`)
		r := churn.expectSkipping("waiting").str("roomId")
		churn.send(`{"type":"leave","roomId":%q}`, r)
		churn.expect("left")
		churn.expect("rooms")
		if i%50 == 49 {
			dropped = ts.s.hub.stats().Clients == 2+20+1 // slow client gone
		}
	}
	if !dropped {
		t.Fatal("slow reader was never disconnected")
	}
	// Other rooms stayed responsive throughout.
	start := time.Now()
	turn(t, h, g, h, room, 0, `{"kind":"rerack"}`, 1)
	if d := time.Since(start); d > time.Second {
		t.Fatalf("other room slow: %v", d)
	}
	var memAfter runtime.MemStats
	runtime.GC()
	runtime.ReadMemStats(&memAfter)
	if grow := int64(memAfter.HeapInuse) - int64(memBefore.HeapInuse); grow > 32<<20 {
		t.Fatalf("heap grew by %d bytes", grow)
	}
}

func TestConnectionLimit(t *testing.T) {
	ts := startServer(t, func(o *Options) { o.MaxConns = 3 })
	a := lobby(t, ts.wsURL, "A")
	lobby(t, ts.wsURL, "B")
	lobby(t, ts.wsURL, "C")
	if _, err := tryDial(t, ts.wsURL, nil, websocket.Dialer{HandshakeTimeout: time.Second}); err == nil {
		t.Fatal("fourth connection accepted")
	}
	a.ws.Close()
	ts.waitStats(t, 2, 0)
	time.Sleep(50 * time.Millisecond)
	lobby(t, ts.wsURL, "D")
}

func TestGracefulShutdown(t *testing.T) {
	ts := startServer(t, nil)
	h, g, _, _ := match(t, ts)
	l := lobby(t, ts.wsURL, "Lobby")
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	ts.hs.Shutdown(ctx)
	ts.s.Close()
	for _, c := range []*tclient{h, g, l} {
		if code := c.expectClosed(); code != closeGoingAway {
			t.Fatalf("close code %d", code)
		}
	}
}

// Internet mode: access key and port selection.

func TestAccessKey(t *testing.T) {
	const key = "s3cret-key-0123456789"
	ts := startServer(t, func(o *Options) { o.AccessKey = key })
	// Health stays public so the host's health check works.
	res, err := http.Get(ts.httpURL + "/health")
	if err != nil {
		t.Fatal(err)
	}
	res.Body.Close()
	if res.StatusCode != 200 {
		t.Fatalf("health %d", res.StatusCode)
	}
	for _, auth := range []string{"", "Bearer", "Bearer ", "Bearer wrong-key-0123456789", "bearer " + key, key, "Basic " + key, "Bearer " + key + "x"} {
		hdr := http.Header{}
		if auth != "" {
			hdr.Set("Authorization", auth)
		}
		_, res, err := websocket.DefaultDialer.Dial(ts.wsURL, hdr)
		if err == nil || res == nil || res.StatusCode != http.StatusUnauthorized {
			t.Fatalf("auth %q: err=%v res=%v, want 401", auth, err, res)
		}
	}
	ts.waitStats(t, 0, 0)
	// The right key gets a normal lobby; the Origin rule still applies.
	ok := http.Header{"Authorization": {"Bearer " + key}}
	for _, name := range []string{"Alex", "Sam"} {
		ws, _, err := websocket.DefaultDialer.Dial(ts.wsURL, ok)
		if err != nil {
			t.Fatal(err)
		}
		ws.WriteMessage(websocket.TextMessage, []byte(fmt.Sprintf(`{"type":"hello","version":1,"name":%q}`, name)))
		var m map[string]any
		if err := ws.ReadJSON(&m); err != nil || m["type"] != "welcome" {
			t.Fatalf("welcome: %v %v", m, err)
		}
		ws.Close()
	}
	withOrigin := http.Header{"Authorization": {"Bearer " + key}, "Origin": {"https://evil.example"}}
	if _, res, err := websocket.DefaultDialer.Dial(ts.wsURL, withOrigin); err == nil || res.StatusCode != http.StatusForbidden {
		t.Fatalf("origin with key: %v", err)
	}
}

func TestCheckKeyAndPort(t *testing.T) {
	cases := []struct {
		key    string
		public bool
		ok     bool
	}{
		{"", false, true},
		{"", true, false},
		{"short", true, false},
		{"short", false, false},
		{"0123456789abcdef", true, true},
		{"with space 0123456789", true, false},
		{"ümlaut-0123456789abc", true, false},
	}
	for _, tc := range cases {
		if err := checkKey(tc.key, tc.public); (err == nil) != tc.ok {
			t.Errorf("checkKey(%q, %v) = %v", tc.key, tc.public, err)
		}
	}
	for env, want := range map[string]int{"": 10000, "8080": 8080, "10000": 10000} {
		if p, err := publicPort(env); err != nil || p != want {
			t.Errorf("publicPort(%q) = %d, %v", env, p, err)
		}
	}
	for _, env := range []string{"x", "0", "70000", "-1"} {
		if _, err := publicPort(env); err == nil {
			t.Errorf("publicPort(%q) accepted", env)
		}
	}
}
