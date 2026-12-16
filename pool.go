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

// poolSupported reports whether the upgrade request opted in to pool.
func poolSupported(r *http.Request) bool {
	return r.Header.Get("X-Snooker-Pool") == "1"
}

// poolActions are the only action kinds a pool match uses. Nominations,
// foul decisions and re-rack offers are snooker only.
var poolActions = map[string]bool{"shot": true, "place": true}

// Cue-ball placement limits in metres (the playing surface minus one ball
// radius).
const (
	poolMaxX = 1.241425
	poolMaxY = 0.606425
)

// poolPlaceInBounds checks a canonical place action. The host still checks
// the exact spot and overlaps.
func poolPlaceInBounds(x, y float64) bool {
	return math.Abs(x) <= poolMaxX && math.Abs(y) <= poolMaxY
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
func placeInBounds(action []byte) bool {
	var a placeAction
	return json.Unmarshal(action, &a) == nil && poolPlaceInBounds(a.X, a.Y)
}
