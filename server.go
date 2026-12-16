package main

import (
	"crypto/rand"
	"crypto/sha256"
	"crypto/subtle"
	"io"
	"log/slog"
	"net"
	"net/http"
	"strings"
	"sync"
	"time"
	"unicode/utf8"

	"snookerlan/internal/liveaim"
)

// Options holds limits and timeouts. Zero values take the defaults below;
// tests shorten them.
type Options struct {
	HelloTimeout    time.Duration         // first valid hello
	ValidateTimeout time.Duration         // host answers validate
	SettleTimeout   time.Duration         // host sends state after accepted
	AckTimeout      time.Duration         // guest acknowledges state
	PingInterval    time.Duration         // WebSocket ping cadence
	PongWait        time.Duration         // close if nothing arrives for this long
	WriteTimeout    time.Duration         // per write
	MaxConns        int                   // simultaneous TCP connections
	OutQueue        int                   // queued outgoing messages per socket
	MaxMessage      int64                 // bytes per complete inbound message
	RatePerSec      float64               // sustained inbound messages per socket
	Burst           float64               // inbound burst per socket
	MaxErrors       int                   // consecutive rejected messages before disconnect
	AimRatePerSec   float64               // sustained live-aim frames per socket before disconnect
	AimBurst        float64               // live-aim burst per socket before disconnect
	Draw            func() int            // opening player draw, 0 or 1
	PoolRack        func() ([]int, error) // opening 8-ball rack
	AccessKey       string                // if set, /ws requires "Authorization: Bearer <key>"
	Logger          *slog.Logger
}

func (o *Options) setDefaults() {
	def := func(d *time.Duration, v time.Duration) {
		if *d == 0 {
			*d = v
		}
	}
	def(&o.HelloTimeout, 10*time.Second)
	def(&o.ValidateTimeout, 10*time.Second)
	def(&o.SettleTimeout, 60*time.Second)
	def(&o.AckTimeout, 60*time.Second)
	def(&o.PingInterval, 15*time.Second)
	def(&o.PongWait, 45*time.Second)
	def(&o.WriteTimeout, 5*time.Second)
	if o.MaxConns == 0 {
		o.MaxConns = 64
	}
	if o.OutQueue == 0 {
		o.OutQueue = 64
	}
	if o.MaxMessage == 0 {
		o.MaxMessage = 64 << 10
	}
	if o.RatePerSec == 0 {
		o.RatePerSec = 20
	}
	if o.Burst == 0 {
		o.Burst = 40
	}
	if o.AimRatePerSec == 0 {
		o.AimRatePerSec = 60 // phones send 15/s; the relay forwards at most 24/s
	}
	if o.AimBurst == 0 {
		o.AimBurst = 120
	}
	if o.MaxErrors == 0 {
		o.MaxErrors = 20
	}
	if o.Draw == nil {
		o.Draw = randomSeat
	}
	if o.PoolRack == nil {
		o.PoolRack = poolRack
	}
	if o.Logger == nil {
		o.Logger = slog.New(slog.NewTextHandler(io.Discard, nil))
	}
}

// randomSeat draws 0 or 1 uniformly from crypto/rand.
func randomSeat() int {
	var b [1]byte
	rand.Read(b[:]) // never fails since Go 1.24
	return int(b[0] & 1)
}

// newID returns an opaque, unguessable identifier.
func newID(prefix string) string { return prefix + rand.Text() }

// Server is the HTTP side: the two routes and the connection bookkeeping.
type Server struct {
	opts Options
	log  *slog.Logger
	hub  *hub
	ws   transport

	mu     sync.Mutex
	conns  map[*client]struct{}
	closed bool
	wg     sync.WaitGroup
}

func NewServer(opts Options) *Server {
	opts.setDefaults()
	s := &Server{opts: opts, log: opts.Logger, hub: newHub(opts), conns: make(map[*client]struct{})}
	s.ws = newTransport(opts)
	go s.hub.run()
	return s
}

func (s *Server) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /health", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.Header().Set("Cache-Control", "no-store")
		io.WriteString(w, `{"ok":true,"version":1}`)
	})
	mux.HandleFunc("GET /ws", s.serveWS)
	return mux
}

// newHTTPServer applies the HTTP limits. The handler sees only the two routes.
func (s *Server) newHTTPServer() *http.Server {
	return &http.Server{
		Handler:           s.Handler(),
		ReadHeaderTimeout: 5 * time.Second,
		ReadTimeout:       10 * time.Second, // cleared once a socket is upgraded
		WriteTimeout:      10 * time.Second, // cleared once a socket is upgraded
		IdleTimeout:       30 * time.Second,
		MaxHeaderBytes:    8 << 10,
		ErrorLog:          slog.NewLogLogger(s.log.Handler(), slog.LevelWarn),
	}
}

// Serve runs HTTP on ln with the connection limit and returns the
// http.Server so the caller can shut it down.
func (s *Server) Serve(ln net.Listener) *http.Server {
	hs := s.newHTTPServer()
	go hs.Serve(newLimitListener(ln, s.opts.MaxConns))
	return hs
}

func (s *Server) serveWS(w http.ResponseWriter, r *http.Request) {
	if !s.authorized(r) {
		w.Header().Set("WWW-Authenticate", `Bearer realm="snooker"`)
		http.Error(w, http.StatusText(http.StatusUnauthorized), http.StatusUnauthorized)
		s.log.Info("upgrade refused", "remote", r.RemoteAddr, "err", "missing or wrong access key")
		return
	}
	conn, err := s.ws.upgrade(w, r)
	if err != nil {
		s.log.Info("upgrade refused", "remote", r.RemoteAddr, "err", err)
		return
	}
	c := newClient(conn, s.opts.OutQueue, r.RemoteAddr)
	c.supportsAim = liveaim.Supported(r) // set before the hub sees c; never changes
	c.supportsPool = poolSupported(r)    // likewise
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		conn.closeNow()
		return
	}
	s.conns[c] = struct{}{}
	s.wg.Add(2)
	s.mu.Unlock()
	// Register before the reader starts so the hub sees events in order.
	if !s.hub.post(event{kind: evRegister, c: c}) {
		c.shutdown(closeGoingAway, "server shutting down")
	}
	go s.writeLoop(c)
	go s.readLoop(c)
}

// authorized checks the access key in constant time. Comparing digests
// hides the key length too.
func (s *Server) authorized(r *http.Request) bool {
	if s.opts.AccessKey == "" {
		return true
	}
	got, ok := strings.CutPrefix(r.Header.Get("Authorization"), "Bearer ")
	if !ok {
		return false
	}
	a := sha256.Sum256([]byte(got))
	b := sha256.Sum256([]byte(s.opts.AccessKey))
	return subtle.ConstantTimeCompare(a[:], b[:]) == 1
}

// readLoop parses messages for the hub. Transport abuse (binary frames,
// invalid UTF-8, oversized messages, flooding) closes the socket.
func (s *Server) readLoop(c *client) {
	defer func() {
		c.shutdown(closeNormal, "")
		s.hub.post(event{kind: evUnregister, c: c})
		s.wg.Done()
	}()
	msgs := newBucket(s.opts.RatePerSec, s.opts.Burst)
	aims := newBucket(s.opts.AimRatePerSec, s.opts.AimBurst)
	c.conn.setReadDeadline(time.Now().Add(s.opts.HelloTimeout))
	for {
		text, data, err := c.conn.read()
		if err != nil {
			if code, reason, ok := closeForReadError(err); ok {
				c.shutdown(code, reason)
			}
			return
		}
		c.conn.setReadDeadline(time.Now().Add(s.opts.PongWait))
		if !text {
			c.shutdown(closeUnsupported, "binary messages are not supported")
			return
		}
		if !utf8.Valid(data) {
			c.shutdown(closeInvalidData, "invalid UTF-8")
			return
		}
		in, perr := parseMessage(data)
		// Camera frames have their own, larger abuse limit so 15 samples a
		// second never eat into the budget for match messages.
		bucket := msgs
		if perr == nil && in.Type == "aim" {
			bucket = aims
		}
		if !bucket.take(time.Now()) {
			c.shutdown(closePolicy, "too many messages")
			return
		}
		if !s.hub.post(event{kind: evMessage, c: c, in: in, perr: perr}) {
			return
		}
	}
}

// bucket is a token-bucket rate limiter owned by one reader goroutine.
type bucket struct {
	rate, burst, tokens float64
	last                time.Time
}

func newBucket(rate, burst float64) *bucket {
	return &bucket{rate: rate, burst: burst, tokens: burst, last: time.Now()}
}

func (b *bucket) take(now time.Time) bool {
	b.tokens = min(b.burst, b.tokens+now.Sub(b.last).Seconds()*b.rate)
	b.last = now
	if b.tokens < 1 {
		return false
	}
	b.tokens--
	return true
}

// writeLoop is the only writer of messages on the socket, in queue order.
func (s *Server) writeLoop(c *client) {
	defer func() {
		c.conn.closeNow()
		s.mu.Lock()
		delete(s.conns, c)
		s.mu.Unlock()
		s.wg.Done()
	}()
	ping := time.NewTicker(s.opts.PingInterval)
	defer ping.Stop()
	for {
		select {
		case <-c.done:
			// Deliver what is already queued (an error before a close, say),
			// then the close frame, all within one write timeout.
			deadline := time.Now().Add(s.opts.WriteTimeout)
			for {
				select {
				case b := <-c.out:
					if c.conn.write(b, deadline) != nil {
						return
					}
					continue
				default:
				}
				break
			}
			code, reason := c.closeReason()
			c.conn.writeClose(code, reason, deadline)
			return
		case b := <-c.out:
			if err := c.conn.write(b, time.Now().Add(s.opts.WriteTimeout)); err != nil {
				c.shutdown(closeAbnormal, "write failed")
				return
			}
		case <-ping.C:
			if err := c.conn.ping(time.Now().Add(s.opts.WriteTimeout)); err != nil {
				c.shutdown(closeAbnormal, "ping failed")
				return
			}
		}
	}
}

// Close ends every socket with "going away" and waits briefly for them.
func (s *Server) Close() {
	s.mu.Lock()
	s.closed = true
	conns := make([]*client, 0, len(s.conns))
	for c := range s.conns {
		conns = append(conns, c)
	}
	s.mu.Unlock()
	s.hub.stop()
	for _, c := range conns {
		c.shutdown(closeGoingAway, "server shutting down")
	}
	done := make(chan struct{})
	go func() { s.wg.Wait(); close(done) }()
	select {
	case <-done:
	case <-time.After(s.opts.WriteTimeout + time.Second):
	}
}

// client is one socket. The hub-owned fields are touched only by the hub
// goroutine.
type client struct {
	id     string
	remote string
	conn   wsConn
	out    chan []byte
	done   chan struct{}
	once   sync.Once
	code   int
	reason string

	supportsAim  bool // request carried X-Snooker-Live-Aim: 1
	supportsPool bool // request carried X-Snooker-Pool: 1 and X-Snooker-Pool-Rules: 2

	// hub-owned
	hello    bool
	name     string
	room     *room
	seat     int
	gone     bool
	dropping bool
	errs     int
}

func newClient(conn wsConn, queue int, remote string) *client {
	return &client{id: newID("p"), remote: remote, conn: conn,
		out: make(chan []byte, queue), done: make(chan struct{})}
}

// shutdown asks the writer to close the socket. The first call wins.
func (c *client) shutdown(code int, reason string) {
	c.once.Do(func() {
		c.code, c.reason = code, reason
		close(c.done)
	})
}

func (c *client) closeReason() (int, string) {
	<-c.done
	return c.code, c.reason
}

// limitListener closes connections beyond max at once instead of queueing
// them.
type limitListener struct {
	net.Listener
	sem chan struct{}
}

func newLimitListener(ln net.Listener, max int) net.Listener {
	return &limitListener{Listener: ln, sem: make(chan struct{}, max)}
}

func (l *limitListener) Accept() (net.Conn, error) {
	for {
		c, err := l.Listener.Accept()
		if err != nil {
			return nil, err
		}
		select {
		case l.sem <- struct{}{}:
			return &limitConn{Conn: c, sem: l.sem}, nil
		default:
			c.Close()
		}
	}
}

type limitConn struct {
	net.Conn
	sem  chan struct{}
	once sync.Once
}

func (c *limitConn) Close() error {
	err := c.Conn.Close()
	c.once.Do(func() { <-c.sem })
	return err
}

// WebSocket close codes (RFC 6455, section 7.4.1).
const (
	closeNormal      = 1000
	closeGoingAway   = 1001
	closeProtocol    = 1002
	closeUnsupported = 1003
	closeAbnormal    = 1006 // reserved: local bookkeeping only, never sent
	closeInvalidData = 1007
	closePolicy      = 1008
	closeTooBig      = 1009
)
