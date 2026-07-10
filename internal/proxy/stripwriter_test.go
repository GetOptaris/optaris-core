package proxy

import (
	"net/http/httptest"
	"testing"
)

// writeInChunks feeds s to the writer in size-byte slices (simulating arbitrary network chunk
// boundaries).
func writeInChunks(sw *usageStripWriter, s string, size int) {
	b := []byte(s)
	for i := 0; i < len(b); i += size {
		j := i + size
		if j > len(b) {
			j = len(b)
		}
		_, _ = sw.Write(b[i:j])
	}
}

// TestStripWriter_ByteExact: non-usage frames pass through byte-for-byte, only usage-only frames
// are dropped whole; and regardless of how the bytes are chunked (including splitting a usage frame
// in half), the result is identical.
func TestStripWriter_ByteExact(t *testing.T) {
	const (
		f1    = "data: {\"choices\":[{\"delta\":{\"content\":\"hi\"}}]}\n\n"
		f2    = "data: {\"choices\":[{\"delta\":{\"content\":\" world\"}}]}\n\n"
		usage = "data: {\"choices\":[],\"usage\":{\"total_tokens\":15}}\n\n"
		done  = "data: [DONE]\n\n"
	)
	in := f1 + f2 + usage + done
	want := f1 + f2 + done // only the usage frame removed

	for _, size := range []int{1, 3, 7, 16, 1000} {
		rec := httptest.NewRecorder()
		sw := newUsageStripWriter(rec, rec)
		writeInChunks(sw, in, size)
		sw.finish()
		if got := rec.Body.String(); got != want {
			t.Errorf("size=%d: got %q\nwant %q", size, got, want)
		}
	}
}

// TestStripWriter_CRLF: tolerates \r\n\r\n event boundaries.
func TestStripWriter_CRLF(t *testing.T) {
	f1 := "data: {\"choices\":[{\"delta\":{\"content\":\"hi\"}}]}\r\n\r\n"
	usage := "data: {\"choices\":[],\"usage\":{\"total_tokens\":15}}\r\n\r\n"
	done := "data: [DONE]\r\n\r\n"
	rec := httptest.NewRecorder()
	sw := newUsageStripWriter(rec, rec)
	writeInChunks(sw, f1+usage+done, 5)
	sw.finish()
	want := f1 + done
	if got := rec.Body.String(); got != want {
		t.Errorf("CRLF: got %q\nwant %q", got, want)
	}
}

// TestStripWriter_KeepsNonUsage: with no usage frame, everything passes through, not a byte off.
func TestStripWriter_KeepsNonUsage(t *testing.T) {
	in := "data: {\"choices\":[{\"delta\":{\"content\":\"hi\"}}]}\n\n" + "data: [DONE]\n\n"
	rec := httptest.NewRecorder()
	sw := newUsageStripWriter(rec, rec)
	writeInChunks(sw, in, 4)
	sw.finish()
	if got := rec.Body.String(); got != in {
		t.Errorf("no usage frame should pass through in full: got %q want %q", got, in)
	}
}

// TestStripWriter_FinishDropsTrailingUsage: a trailing usage frame not terminated by a blank line
// is also stripped at finish.
func TestStripWriter_FinishDropsTrailingUsage(t *testing.T) {
	f1 := "data: {\"choices\":[{\"delta\":{\"content\":\"hi\"}}]}\n\n"
	trailingUsage := "data: {\"choices\":[],\"usage\":{\"total_tokens\":9}}\n" // no trailing blank line
	rec := httptest.NewRecorder()
	sw := newUsageStripWriter(rec, rec)
	writeInChunks(sw, f1+trailingUsage, 6)
	sw.finish()
	if got := rec.Body.String(); got != f1 {
		t.Errorf("an unterminated trailing usage frame should be stripped: got %q want %q", got, f1)
	}
}
