// Package sse frames and classifies the streaming responses of the four upstream formats (OpenAI
// Chat / OpenAI Responses / Claude / Gemini), the atomic bedrock of the gateway's "judging
// success/failure by protocol".
//
// It is **pure functions / pure parsing**: it makes no network requests and touches no proxy. Two
// responsibilities:
//   - Scanner: incrementally fed bytes, emits raw SSE frames (handles half-frames spanning TCP
//     packets, multi-line data).
//   - Classifier: dispatches four implementations by model.Format, producing a unified verdict per
//     frame (ignore / start event / content / first content / end event + usage location).
//
// Downstream reuse (the parser is the single source of event verdicts): routing uses the "first
// content-bearing event" to time the first token, the proxy uses the "start event" for the commit
// line and failure verdict, and usage extraction uses Usage to get normalized tokens. The verdict
// is produced only once in this package, avoiding "commit point vs first-token timing point"
// semantics drifting across multiple places.
package sse

import (
	"bytes"
	"strings"
)

// Frame is one complete SSE event. Event is the `event:` field value (empty string for "pure-data"
// streams such as OpenAI Chat / Gemini); Data is the content of all this event's `data:` lines
// joined with "\n".
type Frame struct {
	Event string
	Data  string
}

// Scanner incrementally frames the upstream's raw SSE/chunked byte stream. The zero value is
// usable.
//
// Not concurrency-safe: one Scanner per stream, fed serially (a stream is naturally forwarded by a
// single goroutine).
type Scanner struct {
	pending []byte   // leftover line not yet terminated by \n, kept for the next Feed to continue (solves half-frames)
	event   string   // the event field accumulated for the current event
	data    []string // the data lines accumulated for the current event
	sawData bool     // whether a data line appeared in the current block (decides whether a blank line dispatches)
}

// Feed takes a new span of bytes and returns all frames that can be fully cut out this time. Any
// remainder not terminated by a blank line stays in the internal buffer, waiting for the next Feed
// to continue.
func (s *Scanner) Feed(p []byte) []Frame {
	var frames []Frame
	s.pending = append(s.pending, p...)
	for {
		i := bytes.IndexByte(s.pending, '\n')
		if i < 0 {
			break // the rest is a half-line, kept for next time
		}
		line := s.pending[:i]
		s.pending = s.pending[i+1:]
		if f, ok := s.consume(line); ok {
			frames = append(frames, f)
		}
	}
	return frames
}

// Flush emits the trailing half-frame "not terminated by a blank line" at stream end (only if data
// has been accumulated).
//
// It **never synthesizes an end event**: a stream missing [DONE] / message_stop / finishReason
// still shows "no frame has IsEnd" after Flush, letting the proxy judge it as a post-commit
// failure.
func (s *Scanner) Flush() []Frame {
	var frames []Frame
	if len(s.pending) > 0 {
		// the trailing leftover line is parsed as a field line; if it happens to be a blank line (e.g. a
		// stream truncated ending in \r) it dispatches a frame in place, which must be caught.
		if f, ok := s.consume(s.pending); ok {
			frames = append(frames, f)
		}
		s.pending = s.pending[:0]
	}
	if f, ok := s.dispatch(); ok {
		frames = append(frames, f)
	}
	return frames
}

// consume handles one line (already split on \n, \r not yet stripped). A blank line triggers
// dispatch; field lines accumulate into the current event.
func (s *Scanner) consume(raw []byte) (Frame, bool) {
	// strip trailing \r for \r\n line-ending compatibility.
	if n := len(raw); n > 0 && raw[n-1] == '\r' {
		raw = raw[:n-1]
	}
	if len(raw) == 0 {
		return s.dispatch()
	}
	if raw[0] == ':' {
		return Frame{}, false // comment line
	}
	field, value := splitField(raw)
	switch field {
	case "event":
		s.event = value
	case "data":
		s.data = append(s.data, value)
		s.sawData = true
	}
	// id / retry / lines without a colon: ignored.
	return Frame{}, false
}

// dispatch emits the currently accumulated event at a blank line and resets the accumulators. A
// frame is produced only if the block had at least one data line (per SSE: an empty data buffer
// dispatches no message) — comment blocks / pure keep-alives produce no frame.
func (s *Scanner) dispatch() (Frame, bool) {
	if !s.sawData {
		s.reset()
		return Frame{}, false
	}
	f := Frame{Event: s.event, Data: strings.Join(s.data, "\n")}
	s.reset()
	return f, true
}

func (s *Scanner) reset() {
	s.event = ""
	s.data = s.data[:0]
	s.sawData = false
}

// splitField splits one SSE field line into field / value: everything before the first colon is
// field, one leading space after the colon is stripped. With no colon the whole line is field and
// value is empty (per the SSE spec).
func splitField(raw []byte) (field, value string) {
	i := bytes.IndexByte(raw, ':')
	if i < 0 {
		return string(raw), ""
	}
	v := raw[i+1:]
	if len(v) > 0 && v[0] == ' ' {
		v = v[1:]
	}
	return string(raw[:i]), string(v)
}
