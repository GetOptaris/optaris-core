package proxy

import (
	"net/http"
	"net/textproto"
)

// HeaderRequestID is the request-ID header the gateway writes back on every successful response
// (streaming commit / non-streaming success): its value is this request's rc.ReqID (req_ prefix),
// letting the client and server correlate events / captures by the same id for troubleshooting.
const HeaderRequestID = "X-Optaris-Request-Id"

// hopByHop is the set of hop-by-hop headers: meaningful only for a single connection segment;
// forwarding them downstream verbatim breaks connection / chunking semantics. Keys are in
// textproto.CanonicalMIMEHeaderKey-normalized form.
var hopByHop = map[string]struct{}{
	"Connection":          {},
	"Keep-Alive":          {},
	"Proxy-Authenticate":  {},
	"Proxy-Authorization": {},
	"Te":                  {}, // "TE" normalizes to "Te"
	"Trailer":             {},
	"Transfer-Encoding":   {},
	"Upgrade":             {},
}

// stripHopByHopRequestHeaders removes hop-by-hop headers and leftover Content-Length from the
// forwarding request headers, symmetric with copyRespHeaders on the response side:
//   - Hop-by-hop headers: meaningful only for a single connection segment; forwarding them to the
//     upstream breaks connection / chunking semantics (e.g. passing Connection: close kills
//     upstream connection reuse, a leftover Transfer-Encoding clashes with the Transport's own
//     chunking).
//   - Content-Length: the body is replayed from a buffer; net/http sets the length from
//     req.ContentLength, so a leftover old value may not match the actual body.
//
// Content-Encoding is not stripped — the request body is replayed verbatim, so its encoding marker
// must travel with it (opposite of the response side). hopByHop's keys are already in
// CanonicalMIMEHeaderKey form, and h.Del normalizes its argument too, so deleting each set entry is
// enough.
func stripHopByHopRequestHeaders(h http.Header) {
	for k := range hopByHop {
		h.Del(k)
	}
	h.Del("Content-Length")
}

// copyRespHeaders copies the upstream response headers to the downstream ResponseWriter, removing
// hop-by-hop headers and Content-Length / Content-Encoding:
//   - Content-Encoding: after the user's Accept-Encoding was stripped, the Transport's transparent
//     decompression removes it automatically, but skipping it explicitly is safest (what we hold is
//     decompressed plaintext).
//   - Content-Length: streaming has none anyway; for non-streaming what we hold is decompressed
//     plaintext whose length likely differs from the upstream's original — setting it manually
//     would truncate / hang, so let net/http decide it from the bytes actually written.
//
// Shared by streaming commit and non-streaming success. Must be called before WriteHeader. When
// requestID is non-empty, injects the X-Optaris-Request-Id header (Set overrides any upstream
// header of the same name).
func copyRespHeaders(w http.ResponseWriter, resp *http.Response, requestID string) {
	dst := w.Header()
	for k, vs := range resp.Header {
		ck := textproto.CanonicalMIMEHeaderKey(k)
		if _, hop := hopByHop[ck]; hop {
			continue
		}
		if ck == "Content-Length" || ck == "Content-Encoding" {
			continue
		}
		for _, v := range vs {
			dst.Add(ck, v)
		}
	}
	if requestID != "" {
		dst.Set(HeaderRequestID, requestID)
	}
}
