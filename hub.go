package main

import (
	"bytes"
	"encoding/json"
	"log/slog"
	"sort"
	"strconv"
	"sync"
	"time"

	"snookerlan/internal/liveaim"
)

// The hub owns every client, room and match. One goroutine runs it, so all
// membership and state transitions are serialized. It never blocks on the
// network: outgoing messages go into bounded per-connection queues.

type phase int

const (
	phaseValidating phase = iota + 1 // validate sent to host, waiting for accept/reject
	phaseSettling                    // accepted broadcast, waiting for host state
	phaseAcking                      // state forwarded, waiting for guest ack
)

type pending struct {
	id     string
	actor  int
	action json.RawMessage
	phase  phase
	next   int
	winner *int
}

type room struct {
	id       string
	mode     string       // modeSnooker or modePool, fixed at creation
	rack     []int        // pool only: the shared opening rack
	pool     *PoolOptions // pool only: the room's own copy of the table options
	seq      uint64
	players  [2]*client
	names    [2]string
	playing  bool
	starter  int
	revision int64 // last committed revision
	active   int   // seat allowed to play
	pend     *pending
	aim      *liveaim.Relay // live opponent view; nil until the match starts
	timer    *time.Timer
	gen      uint64 // invalidates stale timer events
}

func (r *room) stopTimer() {
	if r.timer != nil {
		r.timer.Stop()
		r.timer = nil
	}
	r.gen++
}

type eventKind int

const (
	evRegister eventKind = iota + 1
	evUnregister
	evMessage
	evHelloTimeout
	evTimeout
	evStats
)

type event struct {
	kind  eventKind
	c     *client
	in    inbound
	perr  *protoError
	room  string
	gen   uint64
	reply chan hubStats
}

type hubStats struct {
	Clients int
	Rooms   int
}

type hub struct {
	opts    Options
	log     *slog.Logger
	events  chan event
	quit    chan struct{}
	stopped chan struct{}
	once    sync.Once

	clients    map[*client]struct{}
	rooms      map[string]*room
	seq        uint64
	lobbyDirty bool
	needRooms  map[*client]bool
	drops      []*client
}

func newHub(opts Options) *hub {
	return &hub{
		opts:      opts,
		log:       opts.Logger,
		events:    make(chan event, 256),
		quit:      make(chan struct{}),
		stopped:   make(chan struct{}),
		clients:   make(map[*client]struct{}),
		rooms:     make(map[string]*room),
		needRooms: make(map[*client]bool),
	}
}

// post hands an event to the hub. It returns false once the hub has stopped.
func (h *hub) post(e event) bool {
	select {
	case h.events <- e:
		return true
	case <-h.stopped:
		return false
	}
}

func (h *hub) stop() {
	h.once.Do(func() { close(h.quit) })
	<-h.stopped
}

func (h *hub) stats() hubStats {
	reply := make(chan hubStats, 1)
	if !h.post(event{kind: evStats, reply: reply}) {
		return hubStats{}
	}
	select {
	case s := <-reply:
		return s
	case <-h.stopped:
		return hubStats{}
	}
}

func (h *hub) run() {
	defer close(h.stopped)
	for {
		select {
		case e := <-h.events:
			h.handle(e)
			h.settle()
		case <-h.quit:
			for c := range h.clients {
				c.shutdown(closeGoingAway, "server shutting down")
			}
			for _, r := range h.rooms {
				r.stopTimer()
			}
			return
		}
	}
}

func (h *hub) handle(e event) {
	switch e.kind {
	case evRegister:
		h.clients[e.c] = struct{}{}
		c := e.c
		time.AfterFunc(h.opts.HelloTimeout, func() { h.post(event{kind: evHelloTimeout, c: c}) })
		h.log.Info("connected", "player", c.id, "remote", c.remote)
	case evUnregister:
		h.disconnect(e.c, "socket closed")
	case evHelloTimeout:
		if _, ok := h.clients[e.c]; ok && !e.c.hello {
			h.kick(e.c, closePolicy, "hello timeout")
		}
	case evTimeout:
		r := h.rooms[e.room]
		if r == nil || r.gen != e.gen || r.pend == nil {
			return
		}
		h.log.Info("action timed out", "room", r.id, "action", r.pend.id, "phase", int(r.pend.phase))
		h.endMatch(r, "timeout", nil)
	case evStats:
		e.reply <- hubStats{Clients: len(h.clients), Rooms: len(h.rooms)}
	case evMessage:
		if _, ok := h.clients[e.c]; !ok {
			return
		}
		h.onMessage(e.c, e.in, e.perr)
	}
}

// settle kicks clients whose queue overflowed and pushes lobby lists. Kicks
// can change the lobby, and pushes can overflow more queues, so it repeats.
func (h *hub) settle() {
	for {
		for len(h.drops) > 0 {
			c := h.drops[0]
			h.drops = h.drops[1:]
			h.kick(c, closePolicy, "slow consumer")
		}
		h.flushLobby()
		if len(h.drops) == 0 {
			return
		}
	}
}

func (h *hub) flushLobby() {
	if !h.lobbyDirty && len(h.needRooms) == 0 {
		return
	}
	// Clients without pool support see only snooker tables. Each list is
	// built at most once per flush.
	var msgs [2][]byte
	for c := range h.clients {
		if c.gone || !c.hello {
			continue
		}
		// Pushes go to idle lobby clients; an explicit list is answered
		// wherever the caller is.
		if h.needRooms[c] || (h.lobbyDirty && c.room == nil) {
			i := 0
			if c.supportsPool {
				i = 1
			}
			if msgs[i] == nil {
				msgs[i] = h.roomsMessage(c.supportsPool)
			}
			h.sendRaw(c, msgs[i])
		}
	}
	h.lobbyDirty = false
	clear(h.needRooms)
}

type roomEntry struct {
	RoomID      string       `json:"roomId"`
	Host        string       `json:"host"`
	Players     int          `json:"players"`
	Capacity    int          `json:"capacity"`
	Mode        string       `json:"mode,omitempty"` // "pool"; snooker omits it
	PoolOptions *PoolOptions `json:"poolOptions,omitempty"`
}

// roomsMessage lists the waiting tables, pool ones only if withPool.
func (h *hub) roomsMessage(withPool bool) []byte {
	waiting := make([]*room, 0, len(h.rooms))
	for _, r := range h.rooms {
		if !r.playing && (withPool || r.mode != modePool) {
			waiting = append(waiting, r)
		}
	}
	sort.Slice(waiting, func(i, j int) bool { return waiting[i].seq > waiting[j].seq })
	list := make([]roomEntry, 0, len(waiting))
	for _, r := range waiting {
		e := roomEntry{RoomID: r.id, Host: r.names[0], Players: 1, Capacity: 2}
		if r.mode == modePool {
			e.Mode, e.PoolOptions = modePool, r.pool
		}
		list = append(list, e)
	}
	return encode(struct {
		Type  string      `json:"type"`
		Rooms []roomEntry `json:"rooms"`
	}{"rooms", list})
}

// encode marshals without HTML escaping.
func encode(v any) []byte {
	var buf bytes.Buffer
	enc := json.NewEncoder(&buf)
	enc.SetEscapeHTML(false)
	if err := enc.Encode(v); err != nil {
		panic(err) // only server-built values are encoded
	}
	return bytes.TrimRight(buf.Bytes(), "\n")
}

func (h *hub) send(c *client, v any) { h.sendRaw(c, encode(v)) }

func (h *hub) sendRaw(c *client, b []byte) {
	if c == nil || c.gone {
		return
	}
	select {
	case c.out <- b:
	default:
		if !c.dropping {
			c.dropping = true
			h.drops = append(h.drops, c)
		}
	}
}

func (h *hub) broadcast(r *room, v any) {
	b := encode(v)
	h.sendRaw(r.players[0], b)
	h.sendRaw(r.players[1], b)
}

type errorMsg struct {
	Type     string `json:"type"`
	Code     string `json:"code"`
	Message  string `json:"message"`
	RoomID   string `json:"roomId,omitempty"`
	Revision *int64 `json:"revision,omitempty"`
}

// fail reports a recoverable error. It never changes room state. Clients that
// keep sending bad messages are disconnected.
func (h *hub) fail(c *client, r *room, code, msg, roomID string) {
	e := errorMsg{Type: "error", Code: code, Message: msg, RoomID: roomID}
	if r != nil && r.playing {
		rev := r.revision
		e.Revision = &rev
	}
	h.send(c, e)
	c.errs++
	h.log.Info("rejected message", "player", c.id, "code", code, "room", roomID)
	if c.errs >= h.opts.MaxErrors {
		h.kick(c, closePolicy, "too many errors")
	}
}

// kick closes a client's socket and cleans up at once.
func (h *hub) kick(c *client, code int, reason string) {
	c.shutdown(code, reason)
	h.disconnect(c, reason)
}

// disconnect removes a client exactly once and cleans up its room.
func (h *hub) disconnect(c *client, reason string) {
	if c.gone {
		return
	}
	c.gone = true
	delete(h.clients, c)
	delete(h.needRooms, c)
	c.shutdown(closeNormal, "")
	h.log.Info("disconnected", "player", c.id, "reason", reason)
	r := c.room
	if r == nil {
		return
	}
	c.room = nil
	if !r.playing {
		h.deleteRoom(r, "host left")
		return
	}
	h.endMatch(r, "disconnect", nil)
}

func (h *hub) deleteRoom(r *room, why string) {
	r.stopTimer()
	delete(h.rooms, r.id)
	h.lobbyDirty = true
	h.log.Info("room closed", "room", r.id, "why", why)
}

type endedMsg struct {
	Type   string `json:"type"`
	RoomID string `json:"roomId"`
	Reason string `json:"reason"`
	Winner *int   `json:"winner"`
}

// endMatch sends the one terminal event to each connected participant,
// destroys the room and returns the participants to the lobby.
func (h *hub) endMatch(r *room, reason string, winner *int) {
	r.stopTimer()
	r.pend = nil
	delete(h.rooms, r.id)
	msg := encode(endedMsg{Type: "ended", RoomID: r.id, Reason: reason, Winner: winner})
	for _, p := range r.players {
		if p == nil {
			continue
		}
		p.room = nil
		if p.gone {
			continue
		}
		h.sendRaw(p, msg)
		h.needRooms[p] = true
	}
	w := "none"
	if winner != nil {
		w = strconv.Itoa(*winner)
	}
	h.log.Info("match ended", "room", r.id, "reason", reason, "winner", w, "revision", r.revision)
}

func (h *hub) onMessage(c *client, in inbound, perr *protoError) {
	if perr != nil {
		h.fail(c, c.room, perr.Code, perr.Message, perr.RoomID)
		return
	}
	if in.Type == "aim" {
		if c.hello {
			h.onAim(c, in)
		}
		return // camera samples never produce errors
	}
	if !c.hello {
		h.onHello(c, in)
		return
	}
	switch in.Type {
	case "hello":
		h.fail(c, nil, codeWrongPhase, "Already greeted.", "")
	case "list":
		h.needRooms[c] = true
		c.errs = 0
	case "create":
		h.onCreate(c, in)
	case "join":
		h.onJoin(c, in)
	case "leave":
		h.onLeave(c, in)
	case "play":
		h.onPlay(c, in)
	case "accept":
		h.onAccept(c, in)
	case "reject":
		h.onReject(c, in)
	case "state":
		h.onState(c, in)
	case "ack":
		h.onAck(c, in)
	}
}

func (h *hub) onHello(c *client, in inbound) {
	if in.Type != "hello" {
		h.fail(c, nil, codeNotReady, "Send hello first.", in.RoomID)
		return
	}
	if in.Version != protocolVersion {
		h.fail(c, nil, codeUnsupportedVersion, "This server speaks protocol version 1.", "")
		h.kick(c, closeProtocol, "unsupported version")
		return
	}
	name, ok := cleanName(in.Name)
	if !ok {
		h.fail(c, nil, codeBadMessage, "Name must be 1 to 24 visible characters.", "")
		return
	}
	c.hello, c.name, c.errs = true, name, 0
	h.send(c, struct {
		Type          string `json:"type"`
		Version       int    `json:"version"`
		PlayerID      string `json:"playerId"`
		PoolSupported bool   `json:"poolSupported,omitempty"`    // only for clients that asked
		PoolRules     int    `json:"poolRulesVersion,omitempty"` // likewise
	}{"welcome", protocolVersion, c.id, c.supportsPool, poolRules(c)})
	h.needRooms[c] = true
	h.log.Info("hello", "player", c.id)
}

func (h *hub) onCreate(c *client, in inbound) {
	if c.room != nil {
		h.fail(c, c.room, codeAlreadyInRoom, "You are already at a table.", c.room.id)
		return
	}
	if in.Mode == modePool && !c.supportsPool {
		h.fail(c, nil, codeForbidden, "8-ball pool is not enabled for this connection.", "")
		return
	}
	h.seq++
	r := &room{id: newID("r"), mode: in.Mode, seq: h.seq}
	if in.Pool != nil {
		opts := *in.Pool // the room keeps its own copy
		r.pool = &opts
	}
	r.players[0], r.names[0] = c, c.name
	h.rooms[r.id] = r
	c.room, c.seat, c.errs = r, 0, 0
	h.send(c, struct {
		Type   string `json:"type"`
		RoomID string `json:"roomId"`
		Seat   int    `json:"seat"`
	}{"waiting", r.id, 0})
	h.lobbyDirty = true
	h.log.Info("room created", "room", r.id, "host", c.id, "mode", r.mode)
}

type startMsg struct {
	Type        string       `json:"type"`
	RoomID      string       `json:"roomId"`
	Mode        string       `json:"mode,omitempty"` // "pool"; snooker omits it
	PoolOptions *PoolOptions `json:"poolOptions,omitempty"`
	Seat        int          `json:"seat"`
	Players     [2]string    `json:"players"`
	Starter     int          `json:"starter"`
	Revision    int64        `json:"revision"`
	Rack        []int        `json:"rack,omitempty"` // pool only; []int, never []byte (base64)
	LiveAim     bool         `json:"liveAim,omitempty"`
}

func (h *hub) onJoin(c *client, in inbound) {
	if c.room != nil {
		h.fail(c, c.room, codeAlreadyInRoom, "You are already at a table.", in.RoomID)
		return
	}
	r := h.rooms[in.RoomID]
	if r == nil {
		h.fail(c, nil, codeRoomNotFound, "That table no longer exists.", in.RoomID)
		h.needRooms[c] = true
		return
	}
	if r.mode == modePool && !c.supportsPool {
		// Old apps never see pool tables; one that knows the ID anyway is
		// refused rather than dropped into a snooker frame.
		h.fail(c, nil, codeForbidden, "This table plays 8-ball pool, which needs an updated app.", in.RoomID)
		h.needRooms[c] = true
		return
	}
	if r.playing || r.players[1] != nil || r.players[0] == nil || r.players[0].gone {
		h.fail(c, nil, codeRoomFull, "Table is full.", in.RoomID)
		h.needRooms[c] = true
		return
	}
	if r.mode == modePool && !r.players[0].supportsPool {
		h.fail(c, nil, codeForbidden, "This table cannot start an 8-ball match.", in.RoomID)
		h.needRooms[c] = true
		return
	}
	var mode string
	var rack []int
	if r.mode == modePool {
		// Draw the rack before committing the join: on failure the table
		// stays open and nothing has changed.
		var err error
		if rack, err = h.opts.PoolRack(); err != nil {
			h.log.Error("pool rack failed", "room", r.id, "err", err)
			h.fail(c, nil, codeBusy, "Could not rack the balls. Please try again.", in.RoomID)
			h.needRooms[c] = true
			return
		}
		mode = modePool
	}
	r.players[1], r.names[1] = c, c.name
	c.room, c.seat, c.errs = r, 1, 0
	r.playing = true
	r.rack = rack
	r.starter = h.opts.Draw() // independent of the rack
	r.active = r.starter
	r.revision = 0
	r.aim = liveaim.New(r.players[0].supportsAim, r.players[1].supportsAim)
	for seat, p := range r.players {
		h.send(p, startMsg{Type: "start", RoomID: r.id, Mode: mode, PoolOptions: r.pool, Seat: seat, Players: r.names,
			Starter: r.starter, Revision: 0, Rack: r.rack, LiveAim: r.aim.Enabled()})
	}
	h.lobbyDirty = true
	h.log.Info("match started", "room", r.id, "mode", r.mode, "guest", c.id, "starter", r.starter, "liveAim", r.aim.Enabled())
}

func (h *hub) onLeave(c *client, in inbound) {
	r := h.roomFor(c, in.RoomID)
	if r == nil {
		return
	}
	c.errs = 0
	if !r.playing {
		c.room = nil
		h.deleteRoom(r, "cancelled")
		h.send(c, struct {
			Type   string `json:"type"`
			RoomID string `json:"roomId"`
		}{"left", r.id})
		return
	}
	winner := 1 - c.seat
	h.log.Info("conceded", "room", r.id, "seat", c.seat)
	h.endMatch(r, "conceded", &winner)
}

// roomFor checks that the message names the sender's own room.
func (h *hub) roomFor(c *client, roomID string) *room {
	if c.room == nil {
		h.fail(c, nil, codeNotInRoom, "You are not at a table.", roomID)
		return nil
	}
	if c.room.id != roomID {
		h.fail(c, c.room, codeForbidden, "That is not your table.", roomID)
		return nil
	}
	return c.room
}

type actionMsg struct {
	Type     string          `json:"type"`
	RoomID   string          `json:"roomId"`
	Revision int64           `json:"revision"`
	ActionID string          `json:"actionId"`
	Actor    int             `json:"actor"`
	Action   json.RawMessage `json:"action"`
}

func (h *hub) onPlay(c *client, in inbound) {
	r := h.roomFor(c, in.RoomID)
	if r == nil {
		return
	}
	switch {
	case !r.playing:
		h.fail(c, r, codeWrongPhase, "The match has not started.", r.id)
	case r.pend != nil:
		h.fail(c, r, codeBusy, "Wait for the current action to finish.", r.id)
	case c.seat != r.active:
		h.fail(c, r, codeNotYourTurn, "It is not your turn.", r.id)
	case in.Revision != r.revision:
		h.fail(c, r, codeStaleRevision, "Revision does not match the table.", r.id)
	case r.mode == modePool && !poolActions[in.Kind]:
		h.fail(c, r, codeBadMessage, "8-ball pool uses only shot and place actions.", r.id)
	case r.mode != modePool && in.Pocket:
		h.fail(c, r, codeBadMessage, "Unexpected field \"action.pocket\".", r.id)
	case r.mode == modePool && in.Kind == "place" && !placeInBounds(r.pool.Feet, in.Action):
		h.fail(c, r, codeBadMessage, "Cue ball placement is off the table.", r.id)
	default:
		p := &pending{id: newID("a"), actor: c.seat, action: in.Action, phase: phaseValidating}
		r.pend = p
		c.errs = 0
		h.send(r.players[0], actionMsg{Type: "validate", RoomID: r.id, Revision: r.revision,
			ActionID: p.id, Actor: p.actor, Action: p.action})
		h.arm(r, h.opts.ValidateTimeout)
		h.log.Info("play requested", "room", r.id, "action", p.id, "seat", c.seat, "revision", r.revision)
	}
}

// pendingFor checks a host or guest reply against the room's pending action.
func (h *hub) pendingFor(c *client, in inbound, seat int, want phase, revOffset int64) (*room, *pending) {
	r := h.roomFor(c, in.RoomID)
	if r == nil {
		return nil, nil
	}
	if !r.playing {
		h.fail(c, r, codeWrongPhase, "The match has not started.", r.id)
		return nil, nil
	}
	if c.seat != seat {
		msg := "Only the host may send this."
		if seat == 1 {
			msg = "Only the guest may send this."
		}
		h.fail(c, r, codeForbidden, msg, r.id)
		return nil, nil
	}
	p := r.pend
	if p == nil || p.phase != want {
		h.fail(c, r, codeWrongPhase, "No action is waiting for this message.", r.id)
		return nil, nil
	}
	if in.Revision != r.revision+revOffset || in.ActionID != p.id {
		h.fail(c, r, codeStaleRevision, "Revision or action does not match.", r.id)
		return nil, nil
	}
	c.errs = 0
	return r, p
}

func (h *hub) onAccept(c *client, in inbound) {
	r, p := h.pendingFor(c, in, 0, phaseValidating, 0)
	if r == nil {
		return
	}
	p.phase = phaseSettling
	h.broadcast(r, actionMsg{Type: "accepted", RoomID: r.id, Revision: r.revision + 1,
		ActionID: p.id, Actor: p.actor, Action: p.action})
	h.arm(r, h.opts.SettleTimeout)
	h.log.Info("play accepted", "room", r.id, "action", p.id)
}

func (h *hub) onReject(c *client, in inbound) {
	r, p := h.pendingFor(c, in, 0, phaseValidating, 0)
	if r == nil {
		return
	}
	r.pend = nil
	r.stopTimer()
	h.broadcast(r, struct {
		Type     string `json:"type"`
		RoomID   string `json:"roomId"`
		Revision int64  `json:"revision"`
		ActionID string `json:"actionId"`
		Reason   string `json:"reason"`
	}{"rejected", r.id, r.revision, p.id, in.Reason})
	h.log.Info("play rejected", "room", r.id, "action", p.id, "reason", in.Reason)
}

func (h *hub) onState(c *client, in inbound) {
	r, p := h.pendingFor(c, in, 0, phaseSettling, 1)
	if r == nil {
		return
	}
	p.phase, p.next, p.winner = phaseAcking, in.Next, in.Winner
	h.sendRaw(r.players[1], stateMessage(r.id, r.revision+1, p.id, in.Next, in.Winner, in.Game))
	h.arm(r, h.opts.AckTimeout)
	h.log.Info("state forwarded", "room", r.id, "action", p.id, "bytes", len(in.Game))
}

// stateMessage is assembled by hand so the game snapshot is forwarded
// byte-for-byte, never decoded or re-encoded.
func stateMessage(roomID string, rev int64, actionID string, next int, winner *int, game json.RawMessage) []byte {
	var b bytes.Buffer
	b.WriteString(`{"type":"state","roomId":`)
	b.Write(encode(roomID))
	b.WriteString(`,"revision":`)
	b.WriteString(strconv.FormatInt(rev, 10))
	b.WriteString(`,"actionId":`)
	b.Write(encode(actionID))
	b.WriteString(`,"next":`)
	b.WriteString(strconv.Itoa(next))
	b.WriteString(`,"winner":`)
	if winner == nil {
		b.WriteString("null")
	} else {
		b.WriteString(strconv.Itoa(*winner))
	}
	b.WriteString(`,"game":`)
	b.Write(game)
	b.WriteString("}")
	return b.Bytes()
}

func (h *hub) onAck(c *client, in inbound) {
	r, p := h.pendingFor(c, in, 1, phaseAcking, 1)
	if r == nil {
		return
	}
	r.stopTimer()
	r.revision++
	r.active = p.next
	r.pend = nil
	h.log.Info("revision committed", "room", r.id, "revision", r.revision, "next", p.next)
	if p.winner != nil {
		h.endMatch(r, "finished", p.winner)
		return
	}
	h.broadcast(r, struct {
		Type     string `json:"type"`
		RoomID   string `json:"roomId"`
		Revision int64  `json:"revision"`
		Next     int    `json:"next"`
	}{"ready", r.id, r.revision, r.active})
}

// onAim relays a live camera sample to the other seat. Room, seat, turn,
// revision and phase all come from server state; anything stale, invalid,
// out of turn or over the relay's rate is dropped without a reply. Samples
// change no state, timers or revisions.
func (h *hub) onAim(c *client, in inbound) {
	r := c.room
	if r == nil || !r.playing || r.aim == nil {
		return
	}
	out := r.aim.Forward(in.Raw, r.id, int(r.revision), r.active, c.seat, r.pend == nil)
	if out != nil {
		h.tryQueueCameraText(r.players[1-c.seat], out)
	}
}

// tryQueueCameraText queues a camera frame only while the socket's queue is
// at most half full, keeping room for match events. Unlike sendRaw it never
// disconnects: a full queue just loses the sample.
func (h *hub) tryQueueCameraText(c *client, b []byte) {
	if c == nil || c.gone || len(c.out) >= cap(c.out)/2 {
		return
	}
	select {
	case c.out <- b:
	default:
	}
}

// arm replaces the room's pending-action timer.
func (h *hub) arm(r *room, d time.Duration) {
	r.stopTimer()
	id, gen := r.id, r.gen
	r.timer = time.AfterFunc(d, func() { h.post(event{kind: evTimeout, room: id, gen: gen}) })
}
