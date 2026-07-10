package proxy

import (
	"bytes"
	"context"
	"net/http"
	"strings"

	"github.com/getoptaris/optaris-core/model"
)

// buildUpstreamRequest rewrites the user request into the request sent to the channel upstream:
//   - URL = trim-trailing-slash(channel BaseURL) + the received request's full path + processed
//     query.
//   - query passes through verbatim; only Gemini swaps ?key= for the channel key and ensures
//     alt=sse when streaming.
//   - headers pass through verbatim, only the auth slot is replaced, position unchanged;
//     **Accept-Encoding is removed** (handing gzip negotiation + transparent decompression back to
//     the Transport; otherwise the Accept-Encoding we forward makes the Transport skip
//     decompression and a gzip-compressed SSE stream fails to parse outright).
//   - body is replayed from a buffer (bytes.NewReader). The caller passes the "forwarding body":
//     for non-OpenAI-Chat-streaming it is in.Body verbatim; for OpenAI Chat streaming it is the
//     body after injecting include_usage (attempt_stream computes it on the fly, not overwriting
//     the in.Body buffer). bytes.NewReader lets http set Content-Length from its length
//     automatically.
//   - the passed ctx is the request context (the caller uses a child ctx of the user request ctx,
//     so client disconnect cancels the upstream).
func buildUpstreamRequest(ctx context.Context, in Input, body []byte) (*http.Request, error) {
	target := strings.TrimRight(in.Channel.BaseURL, "/") + in.Original.URL.Path
	if rq := buildQuery(in); rq != "" {
		target += "?" + rq
	}

	req, err := http.NewRequestWithContext(ctx, in.Original.Method, target, bytes.NewReader(body))
	if err != nil {
		return nil, err
	}

	// Copy the user headers verbatim, then do two strip steps.
	req.Header = in.Original.Header.Clone()
	if req.Header == nil {
		req.Header = make(http.Header)
	}
	// 1) Strip request-direction hop-by-hop headers + leftover Content-Length (symmetric with
	// copyRespHeaders on the response side).
	stripHopByHopRequestHeaders(req.Header)
	// 2) Strip Accept-Encoding: hand compression negotiation back to the Transport (auto gzip +
	// transparent decompression); otherwise forwarding it makes the Transport skip decompression and
	// the gzip-compressed SSE stream fails to parse outright.
	req.Header.Del("Accept-Encoding")

	// Only the auth credential is replaced, position unchanged; the rest of the headers pass through
	// verbatim.
	applyAuth(req, in)
	return req, nil
}

// buildQuery produces the query string used for forwarding. Non-Gemini passes through verbatim;
// Gemini swaps ?key= for the channel key and, when streaming (streamGenerateContent) without
// alt=sse, injects alt=sse (forcing the upstream to reply with SSE; otherwise it returns a
// streaming JSON array that the SSE framer doesn't recognize). Non-streaming generateContent gets
// no injection.
func buildQuery(in Input) string {
	if in.Format != model.FormatGemini {
		return in.Original.URL.RawQuery // pass through verbatim
	}
	q := in.Original.URL.Query()
	if q.Has("key") {
		q.Set("key", in.Channel.APIKey)
	}
	if in.Stream && q.Get("alt") != "sse" {
		q.Set("alt", "sse")
	}
	return q.Encode()
}

// applyAuth replaces the auth credential with the channel api key, position unchanged (per format):
//   - OpenAI Chat / Responses: Authorization: Bearer <key>
//   - Claude: pass through whichever auth header the user used — forward using the same header the
//     user used (value swapped for the channel key). x-api-key takes priority (consistent with
//     extract's fallback order), falling back to Authorization: Bearer only when absent; meanwhile
//     clear the other, unused auth header to keep the user's gateway Key from leaking to the
//     upstream through it.
//   - Gemini: ?key= was already swapped in buildQuery; if the user used the x-goog-api-key header,
//     swap it here.
func applyAuth(req *http.Request, in Input) {
	switch in.Format {
	case model.FormatGemini:
		if req.Header.Get("x-goog-api-key") != "" {
			req.Header.Set("x-goog-api-key", in.Channel.APIKey)
		}
	case model.FormatClaude:
		if req.Header.Get("x-api-key") != "" {
			req.Header.Set("x-api-key", in.Channel.APIKey)
			req.Header.Del("Authorization")
		} else {
			req.Header.Set("Authorization", "Bearer "+in.Channel.APIKey)
			req.Header.Del("x-api-key")
		}
	default: // OpenAI Chat / Responses
		req.Header.Set("Authorization", "Bearer "+in.Channel.APIKey)
	}
}
