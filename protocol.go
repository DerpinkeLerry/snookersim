package main

import (
	"bytes"
	"encoding/json"
	"errors"
	"io"
	"math"
	"regexp"
	"strconv"
	"strings"
	"unicode"
)

const protocolVersion = 1

// Stable error codes sent to clients.
const (
	codeBadMessage         = "bad_message"
	codeUnsupportedVersion = "unsupported_version"
	codeNotReady           = "not_ready"
	codeAlreadyInRoom      = "already_in_room"
	codeRoomNotFound       = "room_not_found"
	codeRoomFull           = "room_full"
	codeNotInRoom          = "not_in_room"
	codeNotYourTurn        = "not_your_turn"
	codeBusy               = "busy"
	codeStaleRevision      = "stale_revision"
	codeWrongPhase         = "wrong_phase"
	codeForbidden          = "forbidden"
)

// inbound is one validated client message. Which fields are meaningful
// depends on Type; the parser guarantees that the required ones were present
// and well formed.
type inbound struct {
	Type     string
	Mode     string       // create: "snooker" or "pool"
	Pool     *PoolOptions // create: validated table options, pool only
	Version  int64
	Name     string
	RoomID   string
	Revision int64
	ActionID string
	Action   json.RawMessage // canonical re-encoding of a validated action
	Kind     string          // the validated action's kind
	Pocket   bool            // the shot called a pocket (pool only)
	Reason   string
	Next     int
	Winner   *int
	Game     json.RawMessage // opaque, byte-for-byte as received
	Raw      []byte          // the original frame, kept only for "aim"
}

// protoError is a recoverable message error: the socket stays open.
type protoError struct {
	Code    string
	Message string
	RoomID  string
}

// messageFields lists, per message type, the allowed fields besides "type"
// and whether each one is required.
var messageFields = map[string]map[string]bool{
	"hello":  {"version": true, "name": true},
	"list":   {},
	"create": {"mode": false, "poolOptions": false},
	"join":   {"roomId": true},
	"leave":  {"roomId": true},
	"play":   {"roomId": true, "revision": true, "action": true},
	"accept": {"roomId": true, "revision": true, "actionId": true},
	"reject": {"roomId": true, "revision": true, "actionId": true, "reason": false},
	"state":  {"roomId": true, "revision": true, "actionId": true, "next": true, "winner": true, "game": true},
	"ack":    {"roomId": true, "revision": true, "actionId": true},
}

func badMessage(msg, roomID string) *protoError {
	return &protoError{Code: codeBadMessage, Message: msg, RoomID: roomID}
}

// decodeObject requires exactly one JSON object and nothing after it.
func decodeObject(data []byte) (map[string]json.RawMessage, error) {
	trimmed := bytes.TrimLeft(data, " \t\r\n")
	if len(trimmed) == 0 || trimmed[0] != '{' {
		return nil, errors.New("Message must be a JSON object.")
	}
	dec := json.NewDecoder(bytes.NewReader(data))
	var m map[string]json.RawMessage
	if err := dec.Decode(&m); err != nil {
		return nil, errors.New("Message is not valid JSON.")
	}
	if _, err := dec.Token(); err != io.EOF {
		return nil, errors.New("Message has trailing data.")
	}
	return m, nil
}

// parseMessage validates the envelope and body of a client message.
func parseMessage(data []byte) (inbound, *protoError) {
	var in inbound
	obj, err := decodeObject(data)
	if err != nil {
		return in, badMessage(err.Error(), "")
	}
	f := fields{m: obj}
	// Echo the room in errors when it is readable.
	if raw, ok := obj["roomId"]; ok {
		var s string
		if json.Unmarshal(raw, &s) == nil && len(s) <= 64 {
			in.RoomID = s
		}
	}
	in.Type = f.str("type", 32)
	if f.err != "" {
		return in, badMessage(f.err, in.RoomID)
	}
	if in.Type == "aim" {
		// Live-aim samples skip strict decoding: the liveaim relay validates
		// them and silently drops bad ones, so they never produce errors.
		in.Raw = data
		return in, nil
	}
	spec, ok := messageFields[in.Type]
	if !ok {
		return in, badMessage("Unknown message type.", in.RoomID)
	}
	for k := range obj {
		if _, allowed := spec[k]; !allowed && k != "type" {
			return in, badMessage("Unexpected field "+strconv.Quote(k)+".", in.RoomID)
		}
	}
	for k, required := range spec {
		if _, present := obj[k]; required && !present {
			return in, badMessage("Field "+strconv.Quote(k)+" is required.", in.RoomID)
		}
	}

	switch in.Type {
	case "hello":
		in.Version = f.integer("version")
		in.Name = f.str("name", 256)
	case "create":
		in.Mode = modeSnooker
		if _, ok := obj["mode"]; ok {
			in.Mode = f.str("mode", 16)
			if f.err == "" && in.Mode != modeSnooker && in.Mode != modePool {
				f.fail("Mode must be \"snooker\" or \"pool\".")
			}
		}
		raw, has := obj["poolOptions"]
		switch {
		case f.err != "":
		case in.Mode == modePool && !has:
			f.fail("Field \"poolOptions\" is required for pool.")
		case in.Mode != modePool && has:
			f.fail("Field \"poolOptions\" is only allowed for pool.")
		case has:
			opts, msg := parsePoolOptions(raw)
			if msg != "" {
				f.fail(msg)
			}
			in.Pool = opts
		}
	case "join", "leave":
		in.RoomID = f.id("roomId")
	case "play":
		in.RoomID = f.id("roomId")
		in.Revision = f.revision("revision")
		if f.err == "" {
			action, kind, pocket, msg := parseAction(obj["action"])
			if msg != "" {
				f.fail(msg)
			}
			in.Action, in.Kind, in.Pocket = action, kind, pocket
		}
	case "accept", "ack":
		in.RoomID = f.id("roomId")
		in.Revision = f.revision("revision")
		in.ActionID = f.id("actionId")
	case "reject":
		in.RoomID = f.id("roomId")
		in.Revision = f.revision("revision")
		in.ActionID = f.id("actionId")
		in.Reason = "illegal_play"
		if _, ok := obj["reason"]; ok {
			in.Reason = f.str("reason", 32)
			if f.err == "" && !reasonRe.MatchString(in.Reason) {
				f.fail("Reason must be 1-32 characters of a-z, 0-9 or _.")
			}
		}
	case "state":
		in.RoomID = f.id("roomId")
		in.Revision = f.revision("revision")
		in.ActionID = f.id("actionId")
		in.Next = f.seat("next")
		in.Winner = f.nullableSeat("winner")
		if f.err == "" {
			game := obj["game"]
			var top map[string]json.RawMessage
			if game[0] != '{' || json.Unmarshal(game, &top) != nil || len(top) == 0 {
				f.fail("Field \"game\" must be a nonempty JSON object.")
			}
			in.Game = game
		}
	}
	if f.err != "" {
		return in, badMessage(f.err, in.RoomID)
	}
	return in, nil
}

var reasonRe = regexp.MustCompile(`^[a-z0-9_]{1,32}$`)

// Action bodies. Encoding them from typed values means the server forwards
// exactly what it validated (duplicate keys or odd spellings cannot slip
// through to the phones).
type shotAction struct {
	Kind  string  `json:"kind"`
	Angle float64 `json:"angle"`
	Power float64 `json:"power"`
	SpinX float64 `json:"spinX"`
	SpinY float64 `json:"spinY"`
	// Pocket is the called pocket (0-5) of a pool shot. A pointer keeps
	// pocket 0 on the wire.
	Pocket *int `json:"pocket,omitempty"`
}

type placeAction struct {
	Kind string  `json:"kind"`
	X    float64 `json:"x"`
	Y    float64 `json:"y"`
}

type nominateAction struct {
	Kind string  `json:"kind"`
	Ball *string `json:"ball"`
}

type chooseAction struct {
	Kind string `json:"kind"`
	Play bool   `json:"play"`
}

type rerackAction struct {
	Kind string `json:"kind"`
}

type acceptRackAction struct {
	Kind     string `json:"kind"`
	Accepted bool   `json:"accepted"`
}

var actionFields = map[string][]string{
	"shot":       {"angle", "power", "spinX", "spinY"},
	"place":      {"x", "y"},
	"nominate":   {"ball"},
	"choose":     {"play"},
	"rerack":     {},
	"acceptRack": {"accepted"},
}

var nominatable = map[string]bool{
	"yellow": true, "green": true, "brown": true, "blue": true, "pink": true, "black": true,
}

// parseAction validates an action body and returns its canonical encoding,
// its kind and whether a shot called a pocket. The hub decides whether the
// room's mode allows the action and the pocket.
func parseAction(raw json.RawMessage) (json.RawMessage, string, bool, string) {
	if len(raw) == 0 || raw[0] != '{' {
		return nil, "", false, "Field \"action\" must be an object."
	}
	var m map[string]json.RawMessage
	if err := json.Unmarshal(raw, &m); err != nil {
		return nil, "", false, "Field \"action\" must be an object."
	}
	f := fields{m: m, prefix: "action."}
	kind := f.str("kind", 16)
	if f.err != "" {
		return nil, "", false, f.err
	}
	want, ok := actionFields[kind]
	if !ok {
		return nil, "", false, "Unknown action kind."
	}
	allowed := map[string]bool{"kind": true}
	if kind == "shot" {
		allowed["pocket"] = true // optional
	}
	for _, k := range want {
		allowed[k] = true
		if _, present := m[k]; !present {
			return nil, "", false, "Field \"action." + k + "\" is required."
		}
	}
	for k := range m {
		if !allowed[k] {
			return nil, "", false, "Unexpected field \"action." + k + "\"."
		}
	}

	var v any
	switch kind {
	case "shot":
		a := shotAction{Kind: kind, Angle: f.number("angle"), Power: f.number("power"),
			SpinX: f.number("spinX"), SpinY: f.number("spinY")}
		if f.err == "" && !(a.Power > 0 && a.Power <= 1) {
			f.fail("Shot power must be in (0, 1].")
		}
		if f.err == "" && a.SpinX*a.SpinX+a.SpinY*a.SpinY > 1.00001 {
			f.fail("Spin magnitude must be at most 1.")
		}
		if raw, ok := m["pocket"]; ok && f.err == "" {
			// Exactly one digit 0-5: no null, sign, fraction or exponent, so
			// the canonical form is the original text.
			if len(raw) != 1 || raw[0] < '0' || raw[0] > '5' {
				f.fail("Field \"action.pocket\" must be an integer from 0 to 5.")
			} else {
				p := int(raw[0] - '0')
				a.Pocket = &p
			}
		}
		v = a
	case "place":
		v = placeAction{Kind: kind, X: f.number("x"), Y: f.number("y")}
	case "nominate":
		a := nominateAction{Kind: kind}
		if string(m["ball"]) != "null" {
			ball := f.str("ball", 16)
			if f.err == "" && !nominatable[ball] {
				f.fail("Ball must be yellow, green, brown, blue, pink, black or null.")
			}
			a.Ball = &ball
		}
		v = a
	case "choose":
		v = chooseAction{Kind: kind, Play: f.boolean("play")}
	case "rerack":
		v = rerackAction{Kind: kind}
	case "acceptRack":
		v = acceptRackAction{Kind: kind, Accepted: f.boolean("accepted")}
	}
	if f.err != "" {
		return nil, "", false, f.err
	}
	out, err := json.Marshal(v)
	if err != nil {
		return nil, "", false, "Field \"action\" could not be encoded."
	}
	_, pocket := m["pocket"]
	return out, kind, pocket, ""
}

// fields reads typed values from a decoded object and keeps the first error.
// Missing fields, explicit null, zero and false are all told apart.
type fields struct {
	m      map[string]json.RawMessage
	prefix string
	err    string
}

func (f *fields) fail(msg string) {
	if f.err == "" {
		f.err = msg
	}
}

func (f *fields) get(k string) (json.RawMessage, bool) {
	raw, ok := f.m[k]
	if !ok {
		f.fail("Field \"" + f.prefix + k + "\" is required.")
		return nil, false
	}
	return raw, true
}

func (f *fields) str(k string, maxBytes int) string {
	raw, ok := f.get(k)
	if !ok {
		return ""
	}
	var s string
	if raw[0] != '"' || json.Unmarshal(raw, &s) != nil {
		f.fail("Field \"" + f.prefix + k + "\" must be a string.")
		return ""
	}
	if len(s) > maxBytes {
		f.fail("Field \"" + f.prefix + k + "\" is too long.")
		return ""
	}
	return s
}

func (f *fields) id(k string) string {
	s := f.str(k, 64)
	if f.err == "" && s == "" {
		f.fail("Field \"" + f.prefix + k + "\" must not be empty.")
	}
	return s
}

var integerRe = regexp.MustCompile(`^-?(0|[1-9][0-9]{0,14})$`)

func (f *fields) integer(k string) int64 {
	raw, ok := f.get(k)
	if !ok {
		return 0
	}
	if !integerRe.Match(raw) {
		f.fail("Field \"" + f.prefix + k + "\" must be an integer.")
		return 0
	}
	n, _ := strconv.ParseInt(string(raw), 10, 64)
	return n
}

func (f *fields) revision(k string) int64 {
	n := f.integer(k)
	if f.err == "" && n < 0 {
		f.fail("Field \"" + f.prefix + k + "\" must not be negative.")
	}
	return n
}

func (f *fields) seat(k string) int {
	raw, ok := f.get(k)
	if !ok {
		return 0
	}
	switch string(raw) {
	case "0":
		return 0
	case "1":
		return 1
	}
	f.fail("Field \"" + f.prefix + k + "\" must be 0 or 1.")
	return 0
}

func (f *fields) nullableSeat(k string) *int {
	raw, ok := f.get(k)
	if !ok {
		return nil
	}
	if string(raw) == "null" {
		return nil
	}
	s := f.seat(k)
	return &s
}

func (f *fields) number(k string) float64 {
	raw, ok := f.get(k)
	if !ok {
		return 0
	}
	if raw[0] != '-' && (raw[0] < '0' || raw[0] > '9') {
		f.fail("Field \"" + f.prefix + k + "\" must be a number.")
		return 0
	}
	v, err := strconv.ParseFloat(string(raw), 64)
	if err != nil || math.IsInf(v, 0) || math.IsNaN(v) {
		f.fail("Field \"" + f.prefix + k + "\" must be a finite number.")
		return 0
	}
	return v
}

func (f *fields) boolean(k string) bool {
	raw, ok := f.get(k)
	if !ok {
		return false
	}
	switch string(raw) {
	case "true":
		return true
	case "false":
		return false
	}
	f.fail("Field \"" + f.prefix + k + "\" must be true or false.")
	return false
}

// cleanName trims a display name and checks it: 1-24 characters (Unicode
// code points), at least one of them visible, no control or formatting
// characters except the zero-width joiner and emoji tag characters.
func cleanName(s string) (string, bool) {
	s = strings.TrimSpace(s)
	n, visible := 0, false
	for _, r := range s {
		switch {
		case unicode.IsControl(r), unicode.In(r, unicode.Zl, unicode.Zp, unicode.Co, unicode.Cs):
			return "", false
		case unicode.Is(unicode.Cf, r) && r != 0x200D && !(r >= 0xE0020 && r <= 0xE007F):
			return "", false
		case !unicode.IsGraphic(r) && !unicode.Is(unicode.Cf, r):
			return "", false // unassigned code points
		}
		if !unicode.IsSpace(r) && !unicode.Is(unicode.Cf, r) && !unicode.Is(unicode.Mn, r) {
			visible = true
		}
		n++
	}
	if n < 1 || n > 24 || !visible {
		return "", false
	}
	return s, true
}
