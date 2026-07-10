package proxy

import (
	"bytes"
	"net/http"

	"github.com/getoptaris/optaris-core/usage"
)

// usageStripWriter wraps http.ResponseWriter to strip, from the SSE stream written to the user, the
// extra usage chunk that OpenAI Chat produces from the injected stream_options.include_usage
// (enabled only when the user didn't ask for usage in the first place).
//
// It splits the bytes flowing through it at SSE event boundaries (blank line, tolerating both \n\n
// and \r\n\r\n): a complete event passes through **verbatim** to the underlying writer (byte-level,
// no re-serialization → all other content is "values unchanged, passed through verbatim"); only a
// matched usage-only event is dropped whole (together with its separating blank line); a half event
// stays buffered to be continued by a later Write/Flush.
//
// usage **extraction** works off the raw bytes attempt_stream feeds to sse.Scanner (not through
// this layer), separate from this layer's **stripping** as two distinct paths — so even when the
// usage chunk is stripped from the user, the stats still get the usage.
type usageStripWriter struct {
	http.ResponseWriter
	flusher http.Flusher
	buf     []byte
}

// newUsageStripWriter wraps w (which must already be confirmed to support Flusher). Constructed
// only for the OpenAI Chat streaming strip case.
func newUsageStripWriter(w http.ResponseWriter, f http.Flusher) *usageStripWriter {
	return &usageStripWriter{ResponseWriter: w, flusher: f}
}

// Write buffers the argument and forwards as many complete events as it can carve out (usage-only
// events are dropped). Returns len(p) to fit io.Writer semantics (the upstream bytes have been
// taken over by this layer; what isn't passed through is normal stripping, not a write failure).
func (s *usageStripWriter) Write(p []byte) (int, error) {
	s.buf = append(s.buf, p...)
	if err := s.drain(); err != nil {
		return 0, err
	}
	return len(p), nil
}

// Flush forwards the complete events already carved out, then flushes the underlying writer (any
// half event stays buffered).
func (s *usageStripWriter) Flush() {
	_ = s.drain()
	s.flusher.Flush()
}

// finish handles, at stream end, the last buffered event "not terminated by a blank line": drop it
// if usage-only, otherwise pass it through verbatim (fallback: a standard OpenAI stream ends with
// `data: [DONE]\n\n`, at which point the buffer is empty and this function is a no-op). Should only
// be called after commit (before commit the underlying writer must not be touched, or it writes an
// implicit 200 header and breaks retries).
func (s *usageStripWriter) finish() {
	if len(s.buf) > 0 {
		if !chatEventIsUsageOnly(s.buf) {
			_, _ = s.ResponseWriter.Write(s.buf)
		}
		s.buf = nil
	}
	s.flusher.Flush()
}

// drain repeatedly carves "complete events" (terminated by a blank line) off the front of the
// buffer and forwards / drops them, until less than one complete event remains.
func (s *usageStripWriter) drain() error {
	for {
		n := eventBoundary(s.buf)
		if n < 0 {
			return nil
		}
		ev := s.buf[:n]
		s.buf = s.buf[n:]
		if chatEventIsUsageOnly(ev) {
			continue // drop the whole segment (including the separating blank line)
		}
		if _, err := s.ResponseWriter.Write(ev); err != nil {
			return err
		}
	}
}

// eventBoundary returns the end position of the first complete SSE event in buf (i.e. the index
// just after the first blank line); less than one complete event → -1. One event = some field
// lines + one blank line. Tolerates \n and \r\n line endings.
func eventBoundary(buf []byte) int {
	i := 0
	for {
		j := bytes.IndexByte(buf[i:], '\n')
		if j < 0 {
			return -1 // no complete line → no complete event
		}
		lineEnd := i + j
		line := buf[i:lineEnd]
		if len(line) > 0 && line[len(line)-1] == '\r' {
			line = line[:len(line)-1]
		}
		i = lineEnd + 1 // step past '\n'
		if len(line) == 0 {
			return i // blank line: the event ends here (including the blank line)
		}
	}
}

// chatEventIsUsageOnly extracts the data payload from a segment of raw SSE event bytes (multi-line
// data joined with \n), and decides whether it is "an OpenAI Chat usage chunk that should be
// stripped".
func chatEventIsUsageOnly(ev []byte) bool {
	var data [][]byte
	for _, raw := range bytes.Split(ev, []byte("\n")) {
		line := raw
		if n := len(line); n > 0 && line[n-1] == '\r' {
			line = line[:n-1]
		}
		if !bytes.HasPrefix(line, []byte("data:")) {
			continue
		}
		v := line[len("data:"):]
		if len(v) > 0 && v[0] == ' ' {
			v = v[1:]
		}
		data = append(data, v)
	}
	if len(data) == 0 {
		return false
	}
	return usage.ChatUsageOnlyChunk(string(bytes.Join(data, []byte("\n"))))
}
