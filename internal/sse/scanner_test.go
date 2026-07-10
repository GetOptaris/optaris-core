package sse_test

import (
	"reflect"
	"testing"

	"github.com/getoptaris/optaris-core/internal/sse"
)

func feedAll(raw string) []sse.Frame {
	var s sse.Scanner
	frames := s.Feed([]byte(raw))
	return append(frames, s.Flush()...)
}

func TestScannerSingleFrame(t *testing.T) {
	got := feedAll("event: message_stop\ndata: {\"type\":\"message_stop\"}\n\n")
	want := []sse.Frame{{Event: "message_stop", Data: `{"type":"message_stop"}`}}
	if !reflect.DeepEqual(got, want) {
		t.Errorf("got %+v, want %+v", got, want)
	}
}

func TestScannerNoLeadingSpace(t *testing.T) {
	// must extract the value correctly even with no space after the colon.
	got := feedAll("data:hi\n\n")
	want := []sse.Frame{{Data: "hi"}}
	if !reflect.DeepEqual(got, want) {
		t.Errorf("got %+v, want %+v", got, want)
	}
}

func TestScannerMultiDataLines(t *testing.T) {
	// multiple data lines are joined with \n.
	got := feedAll("data: a\ndata: b\n\n")
	want := []sse.Frame{{Data: "a\nb"}}
	if !reflect.DeepEqual(got, want) {
		t.Errorf("got %+v, want %+v", got, want)
	}
}

func TestScannerMultipleFramesOneFeed(t *testing.T) {
	got := feedAll("data: 1\n\ndata: 2\n\n")
	want := []sse.Frame{{Data: "1"}, {Data: "2"}}
	if !reflect.DeepEqual(got, want) {
		t.Errorf("got %+v, want %+v", got, want)
	}
}

func TestScannerHalfFrameAcrossFeeds(t *testing.T) {
	// split one frame across two feeds, assert correct stitching.
	var s sse.Scanner
	if f := s.Feed([]byte(`data: {"par`)); len(f) != 0 {
		t.Fatalf("expected no frame mid-feed, got %+v", f)
	}
	got := s.Feed([]byte("t\":1}\n\n"))
	want := []sse.Frame{{Data: `{"part":1}`}}
	if !reflect.DeepEqual(got, want) {
		t.Errorf("got %+v, want %+v", got, want)
	}
}

func TestScannerCRLFAcrossFeeds(t *testing.T) {
	// \r at the end of the previous Feed, \n at the start of the next — still must handle the \r\n
	// line ending correctly.
	var s sse.Scanner
	if f := s.Feed([]byte("data: x\r")); len(f) != 0 {
		t.Fatalf("expected no frame mid-feed, got %+v", f)
	}
	got := s.Feed([]byte("\n\n"))
	want := []sse.Frame{{Data: "x"}}
	if !reflect.DeepEqual(got, want) {
		t.Errorf("got %+v, want %+v", got, want)
	}
}

func TestScannerCommentBlockNoFrame(t *testing.T) {
	// comment / pure keep-alive blocks (no data line) produce no frame.
	got := feedAll(": keep-alive\n\n")
	if len(got) != 0 {
		t.Errorf("comment-only block should not produce a frame, got %+v", got)
	}
}

func TestScannerFlushTrailingUnterminated(t *testing.T) {
	// a trailing half-frame not terminated by a blank line at stream end should be emitted by Flush
	// (e.g. a truncated data: [DONE]).
	var s sse.Scanner
	if f := s.Feed([]byte("data: [DONE]")); len(f) != 0 {
		t.Fatalf("expected no frame before flush, got %+v", f)
	}
	got := s.Flush()
	want := []sse.Frame{{Data: "[DONE]"}}
	if !reflect.DeepEqual(got, want) {
		t.Errorf("got %+v, want %+v", got, want)
	}
}

func TestScannerFlushCRTermination(t *testing.T) {
	// only a lone \r remains after the data line (the final \n is missing), a typical
	// truncated-\r\n-stream case. consume("\r") strips \r into a blank line and dispatches in place;
	// Flush must catch this frame rather than swallow it.
	var s sse.Scanner
	s.Feed([]byte("data: x\n\r"))
	got := s.Flush()
	want := []sse.Frame{{Data: "x"}}
	if !reflect.DeepEqual(got, want) {
		t.Errorf("got %+v, want %+v", got, want)
	}
}

func TestScannerFlushAfterTerminatedNoOp(t *testing.T) {
	// for a normally terminated stream, Flush should not create another frame (no synthesizing an end
	// event).
	var s sse.Scanner
	s.Feed([]byte("data: {\"x\":1}\n\n"))
	if f := s.Flush(); len(f) != 0 {
		t.Errorf("Flush after terminated frame should emit nothing, got %+v", f)
	}
}
