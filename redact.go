package optaris

import (
	"net/http"
	"net/textproto"
	"net/url"
	"strings"
)

// Redaction of auth-type headers / URL keys at the capture exit. Body is always plaintext
// (including the prompt and upstream response); only headers and Gemini's ?key= are redacted —
// high-entropy credentials must not leak out with diagnostic data. Ported from the original
// gateway's captures package.

// redactKeys are the auth-type request headers that must be redacted (in CanonicalMIMEHeaderKey
// normalized form): the user-side Authorization / x-api-key (containing the end user's sk-), and
// the post-swap upstream-side Authorization / x-api-key / x-goog-api-key (containing the real
// upstream key). Both directions go through the same rules.
var redactKeys = map[string]struct{}{
	"Authorization":  {},
	"X-Api-Key":      {},
	"X-Goog-Api-Key": {},
}

// redactHeader clones h and redacts the auth-type headers (other headers are kept as-is); the body
// is not handled here (kept verbatim). Returns nil when h is nil. After Clone it mutates the copy,
// never touching the original header passed in by the caller.
func redactHeader(h http.Header) http.Header {
	if h == nil {
		return nil
	}
	out := h.Clone()
	for k, vs := range out {
		if _, ok := redactKeys[textproto.CanonicalMIMEHeaderKey(k)]; !ok {
			continue
		}
		for i, v := range vs {
			vs[i] = redactValue(v)
		}
	}
	return out
}

// redactValue redacts one auth header value: recognizes and preserves the "Bearer " prefix,
// redacting only the token after it.
func redactValue(v string) string {
	const prefix = "Bearer "
	if strings.HasPrefix(v, prefix) {
		return prefix + maskToken(v[len(prefix):])
	}
	return maskToken(v)
}

// maskToken keeps the first and last 4 chars of the token and replaces the middle with ****; a
// token of length <= 8 is redacted entirely to **** (empty string stays empty).
func maskToken(s string) string {
	if s == "" {
		return ""
	}
	if len(s) <= 8 {
		return "****"
	}
	return s[:4] + "****" + s[len(s)-4:]
}

// redactURLKey redacts the key parameter in the URL query (Gemini upstream credentials go via
// ?key=<real upstream key>). Returns as-is when there is no key parameter or parsing fails.
func redactURLKey(raw string) string {
	u, err := url.Parse(raw)
	if err != nil {
		return raw
	}
	q := u.Query()
	if q.Get("key") == "" {
		return raw
	}
	q.Set("key", maskToken(q.Get("key")))
	u.RawQuery = q.Encode()
	return u.String()
}
