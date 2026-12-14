package main

import (
	"context"
	"encoding/json"
	"fmt"
	"net"
	"net/http"
	"os"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gorilla/websocket"
)

const waitFor = 3 * time.Second

type testServer struct {
	s       *Server
	hs      *http.Server
	wsURL   string
	httpURL string
}

// startServer runs the production HTTP stack on a loopback listener.
func startServer(t *testing.T, mod func(*Options)) *testServer {
	t.Helper()
	return startServerOn(t, "127.0.0.1:0", mod)
}

func startServerOn(t *testing.T, addr string, mod func(*Options)) *testServer {
	t.Helper()
	// Tests send faster than any phone; TestFloodDisconnects restores the
	// production rate limit.
	o := Options{Draw: func() int { return 0 }, RatePerSec: 1000, Burst: 1000}
	if mod != nil {
		mod(&o)
	}
	s := NewServer(o)
	ln, err := net.Listen("tcp4", addr)
	if err != nil {
		t.Fatal(err)
	}
	hs := s.Serve(ln)
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		hs.Shutdown(ctx)
		s.Close()
	})
	host := ln.Addr().String()
	return &testServer{s: s, hs: hs, wsURL: "ws://" + host + "/ws", httpURL: "http://" + host}
}

// waitStats polls the hub until it holds the expected clients and rooms.
func (ts *testServer) waitStats(t *testing.T, clients, rooms int) {
	t.Helper()
	deadline := time.Now().Add(waitFor)
	var st hubStats
	for time.Now().Before(deadline) {
		st = ts.s.hub.stats()
		if st.Clients == clients && st.Rooms == rooms {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("hub has %d clients and %d rooms, want %d and %d", st.Clients, st.Rooms, clients, rooms)
}

type msg struct {
	raw []byte
	m   map[string]json.RawMessage
}

func (m msg) typ() string { return m.str("type") }

func (m msg) str(k string) string {
	var s string
	json.Unmarshal(m.m[k], &s)
	return s
}

func (m msg) num(k string) int64 {
	var n int64
	if err := json.Unmarshal(m.m[k], &n); err != nil {
		panic(fmt.Sprintf("field %s of %s is not an integer", k, m.raw))
	}
	return n
}

func (m msg) rawField(k string) string { return string(m.m[k]) }

func (m msg) String() string { return string(m.raw) }

type tclient struct {
	t        *testing.T
	ws       *websocket.Conn
	msgs     chan msg
	done     chan struct{}
	err      error
	mutePong atomic.Bool
	hold     atomic.Bool // stops reading, to play a slow receiver
}

func dial(t *testing.T, url string) *tclient {
	t.Helper()
	c, err := tryDial(t, url, nil, websocket.Dialer{HandshakeTimeout: waitFor})
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	return c
}

func tryDial(t *testing.T, url string, hdr http.Header, d websocket.Dialer) (*tclient, error) {
	ws, _, err := d.Dial(url, hdr)
	if err != nil {
		return nil, err
	}
	c := &tclient{t: t, ws: ws, msgs: make(chan msg, 1024), done: make(chan struct{})}
	ws.SetPingHandler(func(data string) error {
		if c.mutePong.Load() {
			return nil
		}
		return ws.WriteControl(websocket.PongMessage, []byte(data), time.Now().Add(time.Second))
	})
	t.Cleanup(func() { ws.Close() })
	go c.readLoop()
	return c, nil
}

func (c *tclient) readLoop() {
	defer close(c.done)
	for {
		for c.hold.Load() {
			time.Sleep(5 * time.Millisecond)
		}
		_, data, err := c.ws.ReadMessage()
		if err != nil {
			c.err = err
			return
		}
		var m map[string]json.RawMessage
		if err := json.Unmarshal(data, &m); err != nil {
			c.err = fmt.Errorf("server sent invalid JSON %q", data)
			return
		}
		c.msgs <- msg{raw: data, m: m}
	}
}

func (c *tclient) send(format string, args ...any) {
	c.t.Helper()
	if err := c.ws.WriteMessage(websocket.TextMessage, []byte(fmt.Sprintf(format, args...))); err != nil {
		c.t.Fatalf("send: %v", err)
	}
}

func (c *tclient) next() msg {
	c.t.Helper()
	select {
	case m := <-c.msgs:
		return m
	case <-time.After(waitFor):
		c.t.Fatalf("timed out waiting for a message")
	}
	return msg{}
}

// expect returns the next message and fails unless it has the given type.
func (c *tclient) expect(typ string) msg {
	c.t.Helper()
	m := c.next()
	if m.typ() != typ {
		c.t.Fatalf("got %s, want type %q", m, typ)
	}
	return m
}

// expectSkipping returns the next message of type typ, skipping lobby pushes.
func (c *tclient) expectSkipping(typ string) msg {
	c.t.Helper()
	for {
		m := c.next()
		if m.typ() == typ {
			return m
		}
		if m.typ() != "rooms" {
			c.t.Fatalf("got %s, want type %q", m, typ)
		}
	}
}

func (c *tclient) expectError(code string) msg {
	c.t.Helper()
	m := c.expect("error")
	if m.str("code") != code {
		c.t.Fatalf("got %s, want error code %q", m, code)
	}
	if m.str("message") == "" {
		c.t.Fatalf("error without message: %s", m)
	}
	return m
}

func (c *tclient) expectSilence(d time.Duration) {
	c.t.Helper()
	select {
	case m := <-c.msgs:
		c.t.Fatalf("unexpected message %s", m)
	case <-time.After(d):
	}
}

// expectClosed waits for the server to end the socket and returns the close
// code, or -1 if the connection dropped without a close frame.
func (c *tclient) expectClosed() int {
	c.t.Helper()
	for {
		select {
		case <-c.msgs:
		case <-c.done:
			for len(c.msgs) > 0 {
				<-c.msgs
			}
			if ce, ok := c.err.(*websocket.CloseError); ok {
				return ce.Code
			}
			return -1
		case <-time.After(waitFor):
			c.t.Fatalf("socket still open")
		}
	}
}

func (c *tclient) isOpen() bool {
	select {
	case <-c.done:
		return false
	default:
		return true
	}
}

// lobby connects and completes the hello exchange.
func lobby(t *testing.T, url, name string) *tclient {
	t.Helper()
	c := dial(t, url)
	c.send(`{"type":"hello","version":1,"name":%q}`, name)
	w := c.expect("welcome")
	if w.num("version") != 1 || w.str("playerId") == "" {
		t.Fatalf("bad welcome %s", w)
	}
	c.expect("rooms")
	return c
}

// match creates a room, joins it and checks both start messages.
func match(t *testing.T, ts *testServer) (host, guest *tclient, roomID string, starter int) {
	t.Helper()
	host = lobby(t, ts.wsURL, "Alex")
	guest = lobby(t, ts.wsURL, "Sam")
	host.send(`{"type":"create"}`)
	w := host.expect("waiting")
	roomID = w.str("roomId")
	guest.expect("rooms")
	guest.send(`{"type":"join","roomId":%q}`, roomID)
	hs := host.expect("start")
	gs := guest.expect("start")
	if hs.num("seat") != 0 || gs.num("seat") != 1 {
		t.Fatalf("seats: host %s guest %s", hs, gs)
	}
	for _, s := range []msg{hs, gs} {
		if s.str("roomId") != roomID || s.rawField("players") != `["Alex","Sam"]` || s.num("revision") != 0 {
			t.Fatalf("bad start %s", s)
		}
	}
	if hs.num("starter") != gs.num("starter") {
		t.Fatalf("starters differ: %s / %s", hs, gs)
	}
	return host, guest, roomID, int(hs.num("starter"))
}

// turn runs one complete action: play, validate, accept, accepted, state,
// ack and ready. It returns the action id.
func turn(t *testing.T, host, guest, actor *tclient, roomID string, rev int64, action string, next int) string {
	t.Helper()
	actorSeat := int64(0)
	if actor == guest {
		actorSeat = 1
	}
	actor.send(`{"type":"play","roomId":%q,"revision":%d,"action":%s}`, roomID, rev, action)
	v := host.expect("validate")
	if v.num("revision") != rev || v.num("actor") != actorSeat || v.str("roomId") != roomID {
		t.Fatalf("bad validate %s", v)
	}
	assertSameJSON(t, v.rawField("action"), action)
	id := v.str("actionId")
	host.send(`{"type":"accept","roomId":%q,"revision":%d,"actionId":%q}`, roomID, rev, id)
	for _, c := range []*tclient{host, guest} {
		a := c.expect("accepted")
		if a.num("revision") != rev+1 || a.str("actionId") != id || a.num("actor") != actorSeat {
			t.Fatalf("bad accepted %s", a)
		}
		assertSameJSON(t, a.rawField("action"), action)
	}
	game := fmt.Sprintf(`{"frame":{"player":%d,"points":[0,0]},"balls":[{"id":0,"pocketed":false}]}`, next)
	host.send(`{"type":"state","roomId":%q,"revision":%d,"actionId":%q,"next":%d,"winner":null,"game":%s}`,
		roomID, rev+1, id, next, game)
	s := guest.expect("state")
	if s.num("revision") != rev+1 || s.str("actionId") != id || s.num("next") != int64(next) || s.rawField("winner") != "null" {
		t.Fatalf("bad state %s", s)
	}
	if s.rawField("game") != game {
		t.Fatalf("game changed: %s", s.rawField("game"))
	}
	guest.send(`{"type":"ack","roomId":%q,"revision":%d,"actionId":%q}`, roomID, rev+1, id)
	for _, c := range []*tclient{host, guest} {
		r := c.expect("ready")
		if r.num("revision") != rev+1 || r.num("next") != int64(next) || r.str("roomId") != roomID {
			t.Fatalf("bad ready %s", r)
		}
	}
	return id
}

func assertSameJSON(t *testing.T, got, want string) {
	t.Helper()
	var a, b any
	if err := json.Unmarshal([]byte(got), &a); err != nil {
		t.Fatalf("invalid JSON %s", got)
	}
	json.Unmarshal([]byte(want), &b)
	ja, _ := json.Marshal(a)
	jb, _ := json.Marshal(b)
	if string(ja) != string(jb) {
		t.Fatalf("got %s, want %s", got, want)
	}
}

func repeat(s string, n int) string { return strings.Repeat(s, n) }

func readFile(name string) (string, error) {
	b, err := os.ReadFile(name)
	return string(b), err
}
