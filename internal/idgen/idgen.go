// Package idgen only generates the correlation id for a single request for the engine.
//
// Generating resource ids (channel / group) and the API Key secret string is the consumer's
// responsibility (both config and auth live outside the engine), so the engine needs only this one
// artifact: NewRequestID.
package idgen

import (
	"crypto/rand"
	"encoding/base32"
)

// enc uses standard base32 without padding (A-Z2-7, no trailing '='): convenient for directly
// concatenating prefixes, with a constant length.
var enc = base32.StdEncoding.WithPadding(base32.NoPadding)

// randToken reads nBytes of cryptographically random bytes and base32-encodes them.
//
// A failure of crypto/rand.Read means the OS entropy source is broken — an unrecoverable
// system-level fault; continuing to return weak randomness is far more dangerous than crashing
// outright, so we panic rather than swallow the error.
func randToken(nBytes int) string {
	b := make([]byte, nBytes)
	if _, err := rand.Read(b); err != nil {
		panic("idgen: crypto/rand failed: " + err.Error())
	}
	return enc.EncodeToString(b)
}

// NewRequestID generates the correlation id for a single request: req_ + 26 characters (128 bit).
// When the consumer does not supply a correlation id via RouteContext.RequestID, the engine
// generates one as a fallback, doubling as the correlation key for observability events and
// captures.
func NewRequestID() string { return "req_" + randToken(16) }
