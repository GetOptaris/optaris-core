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
	// 冒号后无空格也要正确取值。
	got := feedAll("data:hi\n\n")
	want := []sse.Frame{{Data: "hi"}}
	if !reflect.DeepEqual(got, want) {
		t.Errorf("got %+v, want %+v", got, want)
	}
}

func TestScannerMultiDataLines(t *testing.T) {
	// 多个 data 行用 \n 连接。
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
	// 把一帧拆成两次喂入，断言正确拼接。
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
	// \r 落在上次 Feed 末、\n 在下次开头，仍要正确处理 \r\n 行尾。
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
	// 注释 / 纯 keep-alive 块（无 data 行）不产帧。
	got := feedAll(": keep-alive\n\n")
	if len(got) != 0 {
		t.Errorf("comment-only block should not produce a frame, got %+v", got)
	}
}

func TestScannerFlushTrailingUnterminated(t *testing.T) {
	// 流末未以空行收尾的半帧，Flush 应吐出（如截断的 data: [DONE]）。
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
	// data 行后只剩一个孤立 \r（缺最后的 \n），典型 \r\n 流被截断场景。
	// consume("\r") 去 \r 后变空行会就地派发，Flush 须接住这一帧而非吞掉。
	var s sse.Scanner
	s.Feed([]byte("data: x\n\r"))
	got := s.Flush()
	want := []sse.Frame{{Data: "x"}}
	if !reflect.DeepEqual(got, want) {
		t.Errorf("got %+v, want %+v", got, want)
	}
}

func TestScannerFlushAfterTerminatedNoOp(t *testing.T) {
	// 已正常收尾的流，Flush 不应再造帧（不合成结束事件）。
	var s sse.Scanner
	s.Feed([]byte("data: {\"x\":1}\n\n"))
	if f := s.Flush(); len(f) != 0 {
		t.Errorf("Flush after terminated frame should emit nothing, got %+v", f)
	}
}
