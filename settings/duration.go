package settings

import (
	"encoding/json"
	"time"
)

// Duration is a JSON wrapper around time.Duration: externally it uses a human-readable duration
// string ("20s" / "10m" / "1m30s"), rather than a bare number (avoiding the "seconds or
// milliseconds" ambiguity) or time.Duration's default nanosecond integer. Every timeout / duration
// field in settings uses it.
//
//   - Serialization: emits Go's standard time.Duration.String() (e.g. 60s → "1m0s", 10m → "10m0s").
//   - Deserialization: uses time.ParseDuration, so input may be written in any form such as "60s" /
//     "1m0s" / "10m".
type Duration time.Duration

// MarshalJSON writes the duration as a quoted string (Go's standard String() form).
func (d Duration) MarshalJSON() ([]byte, error) {
	return json.Marshal(time.Duration(d).String())
}

// UnmarshalJSON accepts a duration in string form, parsed with time.ParseDuration. Non-string or
// unparseable input returns an error (on the PATCH path the management interface maps it to
// invalid_request).
func (d *Duration) UnmarshalJSON(b []byte) error {
	var s string
	if err := json.Unmarshal(b, &s); err != nil {
		return err
	}
	parsed, err := time.ParseDuration(s)
	if err != nil {
		return err
	}
	*d = Duration(parsed)
	return nil
}
