package main

// 8-ball pool (Pool-Multiplayer-Server.md). The server owns only the room
// mode and the opening rack; the phones run the rules, exactly as in snooker.

import (
	"crypto/rand"
	"encoding/json"
	"math"
	"math/big"
	"net/http"
)

const (
	modeSnooker = "snooker"
	modePool    = "pool"
)

// poolRulesVersion is the pool contract this server implements. Clients
// must ask for exactly this version.
const poolRulesVersion = 2

// poolSupported reports whether the upgrade request opted in to pool with
// rules v2. Older pool clients are treated like snooker-only clients.
func poolSupported(r *http.Request) bool {
	return r.Header.Get("X-Snooker-Pool") == "1" && r.Header.Get("X-Snooker-Pool-Rules") == "2"
}

// PoolOptions is the table chosen by the pool host. It is fixed for the room
// and sent unchanged in the listing and both start messages.
type PoolOptions struct {
	Feet  int    `json:"feet"`
	Cloth string `json:"cloth"`
}

func (o *PoolOptions) valid() bool {
	return o != nil && o.Feet >= 7 && o.Feet <= 9 &&
		(o.Cloth == "green" || o.Cloth == "grey" || o.Cloth == "blue")
}

// parsePoolOptions strictly decodes {"feet":7|8|9,"cloth":"green"|"grey"|"blue"}.
func parsePoolOptions(raw json.RawMessage) (*PoolOptions, string) {
	const bad = "Field \"poolOptions\" must be {\"feet\":7, 8 or 9,\"cloth\":\"green\", \"grey\" or \"blue\"}."
	if len(raw) == 0 || raw[0] != '{' {
		return nil, bad
	}
	var m map[string]json.RawMessage
	if json.Unmarshal(raw, &m) != nil || len(m) != 2 {
		return nil, bad
	}
	f := fields{m: m, prefix: "poolOptions."}
	o := &PoolOptions{Feet: int(f.integer("feet")), Cloth: f.str("cloth", 8)}
	if f.err != "" {
		return nil, f.err
	}
	if !o.valid() {
		return nil, bad
	}
	return o, ""
}

// poolActions are the only action kinds a pool match uses. Nominations,
// foul decisions and re-rack offers are snooker only.
var poolActions = map[string]bool{"shot": true, "place": true}

// poolPlayingInches is the playing length of each table size.
var poolPlayingInches = map[int]float64{7: 78, 8: 88, 9: 100}

// poolBallRadius is the ball radius in metres.
const poolBallRadius = 0.028575

// poolPlaceInBounds checks a cue-ball spot in metres against the table:
// |x| <= L/2 - r and |y| <= L/4 - r. The host still checks the exact spot and
// overlaps.
func poolPlaceInBounds(feet int, x, y float64) bool {
	const slack = 1e-9 // so a spot exactly on the limit survives rounding
	l := poolPlayingInches[feet] * 0.0254
	return l > 0 && math.Abs(x) <= l/2-poolBallRadius+slack && math.Abs(y) <= l/4-poolBallRadius+slack
}

// poolRack returns the 15 object balls from the apex to the back row, in
// increasing table Y within each row. The eight sits at index 4 and the two
// back corners (indices 10 and 14) hold one solid and one stripe. The other
// balls are a uniform shuffle from crypto/rand, redrawn while the corners
// match.
func poolRack() ([]int, error) {
	balls := []int{1, 2, 3, 4, 5, 6, 7, 9, 10, 11, 12, 13, 14, 15}
	for {
		for i := len(balls) - 1; i > 0; i-- {
			n, err := rand.Int(rand.Reader, big.NewInt(int64(i+1)))
			if err != nil {
				return nil, err
			}
			j := int(n.Int64())
			balls[i], balls[j] = balls[j], balls[i]
		}
		// Inserting the eight at index 4 shifts these corners to 10 and 14.
		if (balls[9] < 8) != (balls[13] < 8) {
			rack := make([]int, 15)
			copy(rack, balls[:4])
			rack[4] = 8
			copy(rack[5:], balls[4:])
			return rack, nil
		}
	}
}

// placeInBounds decodes a canonical place action and checks its bounds.
func placeInBounds(feet int, action []byte) bool {
	var a placeAction
	return json.Unmarshal(action, &a) == nil && poolPlaceInBounds(feet, a.X, a.Y)
}

// poolRules is the rules version announced in welcome, or 0 to omit it.
func poolRules(c *client) int {
	if c.supportsPool {
		return poolRulesVersion
	}
	return 0
}
