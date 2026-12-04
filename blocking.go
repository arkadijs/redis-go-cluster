package redis

import (
	"strconv"
	"strings"
	"time"
)

// blockingTimeout reports how long a command may legitimately block on the server, taken from its own timeout
// argument, so that the read timeout (an idle timeout for ordinary replies) does not cut the wait short:
//
//	BLPOP key [key ...] timeout        BRPOP ...        BZPOPMIN ...        BZPOPMAX ...
//	BRPOPLPUSH source destination timeout
//	BLMOVE source destination LEFT|RIGHT LEFT|RIGHT timeout
//
// The timeout is in seconds (fractions allowed since Redis 6 / Valkey); 0 blocks until an element arrives
// (forever=true). Commands whose first argument is not the key (BLMPOP, BZMPOP, XREAD ...) cannot be routed by
// Do and are not covered.
func blockingTimeout(cmd string, args []interface{}) (d time.Duration, forever, ok bool) {
	switch strings.ToUpper(cmd) {
	case "BLPOP", "BRPOP", "BZPOPMIN", "BZPOPMAX", "BRPOPLPUSH", "BLMOVE":
	default:
		return 0, false, false
	}

	if len(args) < 2 {
		return 0, false, false
	}

	var secs float64

	switch v := args[len(args)-1].(type) {
	case int:
		secs = float64(v)
	case int8:
		secs = float64(v)
	case int16:
		secs = float64(v)
	case int32:
		secs = float64(v)
	case int64:
		secs = float64(v)
	case uint:
		secs = float64(v)
	case uint8:
		secs = float64(v)
	case uint16:
		secs = float64(v)
	case uint32:
		secs = float64(v)
	case uint64:
		secs = float64(v)
	case float32:
		secs = float64(v)
	case float64:
		secs = v
	case string:
		f, err := strconv.ParseFloat(v, 64)
		if err != nil {
			return 0, false, false
		}

		secs = f
	case []byte:
		f, err := strconv.ParseFloat(string(v), 64)
		if err != nil {
			return 0, false, false
		}

		secs = f
	default:
		return 0, false, false
	}

	switch {
	case secs < 0 || secs != secs: // invalid: the server will reject it at once
		return 0, false, false
	case secs == 0:
		return 0, true, true
	case secs > float64(24*time.Hour/time.Second):
		return 0, true, true
	}

	return time.Duration(secs * float64(time.Second)), false, true
}
