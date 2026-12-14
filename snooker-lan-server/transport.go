package main

// The single WebSocket transport adapter. Everything that touches
// github.com/gorilla/websocket lives in this file. See README.md for why the
// official golang.org/x/net/websocket package was not usable.

import (
	"errors"
	"net/http"
	"time"

	"github.com/gorilla/websocket"
)

type transport struct {
	up       websocket.Upgrader
	maxBytes int64
	pongWait time.Duration
}

type wsConn interface {
	read() (text bool, data []byte, err error)
	write(b []byte, deadline time.Time) error
	ping(deadline time.Time) error
	writeClose(code int, reason string, deadline time.Time)
	setReadDeadline(t time.Time)
	closeNow()
}

func newTransport(o Options) transport {
	return transport{
		maxBytes: o.MaxMessage,
		pongWait: o.PongWait,
		up: websocket.Upgrader{
			HandshakeTimeout:  5 * time.Second,
			ReadBufferSize:    4096,
			WriteBufferSize:   4096,
			EnableCompression: false,
			// Native clients send no Origin. Any Origin means a browser page
			// is trying to reach the LAN service, so refuse it. This is not
			// authentication.
			CheckOrigin: func(r *http.Request) bool { return len(r.Header.Values("Origin")) == 0 },
			Error: func(w http.ResponseWriter, r *http.Request, status int, reason error) {
				http.Error(w, http.StatusText(status), status)
			},
		},
	}
}

func (t transport) upgrade(w http.ResponseWriter, r *http.Request) (wsConn, error) {
	if len(r.Header.Values("Origin")) > 0 {
		http.Error(w, http.StatusText(http.StatusForbidden), http.StatusForbidden)
		return nil, errors.New("origin header present")
	}
	ws, err := t.up.Upgrade(w, r, nil)
	if err != nil {
		return nil, err
	}
	// The limit applies to the whole message, fragments included, and is
	// checked from frame headers before the payload is read.
	ws.SetReadLimit(t.maxBytes)
	pongWait := t.pongWait
	ws.SetPongHandler(func(string) error {
		return ws.SetReadDeadline(time.Now().Add(pongWait))
	})
	return &gorillaConn{ws: ws}, nil
}

type gorillaConn struct{ ws *websocket.Conn }

func (g *gorillaConn) read() (bool, []byte, error) {
	mt, data, err := g.ws.ReadMessage()
	if err != nil {
		return false, nil, err
	}
	return mt == websocket.TextMessage, data, nil
}

func (g *gorillaConn) write(b []byte, deadline time.Time) error {
	g.ws.SetWriteDeadline(deadline)
	return g.ws.WriteMessage(websocket.TextMessage, b)
}

func (g *gorillaConn) ping(deadline time.Time) error {
	return g.ws.WriteControl(websocket.PingMessage, nil, deadline)
}

func (g *gorillaConn) writeClose(code int, reason string, deadline time.Time) {
	if code == closeAbnormal || code == 1005 {
		return // reserved codes, never sent on the wire
	}
	g.ws.WriteControl(websocket.CloseMessage, websocket.FormatCloseMessage(code, reason), deadline)
}

func (g *gorillaConn) setReadDeadline(t time.Time) { g.ws.SetReadDeadline(t) }

func (g *gorillaConn) closeNow() { g.ws.Close() }

// closeForReadError maps read failures to the close code to send, if any.
func closeForReadError(err error) (int, string, bool) {
	if errors.Is(err, websocket.ErrReadLimit) {
		return closeTooBig, "message too big", true
	}
	var ce *websocket.CloseError
	if errors.As(err, &ce) {
		return 0, "", false // the peer closed; gorilla already answered
	}
	return closeAbnormal, "read failed", true
}
