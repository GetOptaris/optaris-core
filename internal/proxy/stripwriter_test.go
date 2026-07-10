package proxy

import (
	"net/http/httptest"
	"testing"
)

// writeInChunks 把 s 按 size 字节一截喂给 writer（模拟任意网络分块边界）。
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

// TestStripWriter_ByteExact：非 usage 帧字节原样透传、唯独 usage-only 帧整段丢弃；
// 且无论字节如何分块（含把 usage 帧劈成两半），结果一致。
func TestStripWriter_ByteExact(t *testing.T) {
	const (
		f1    = "data: {\"choices\":[{\"delta\":{\"content\":\"hi\"}}]}\n\n"
		f2    = "data: {\"choices\":[{\"delta\":{\"content\":\" world\"}}]}\n\n"
		usage = "data: {\"choices\":[],\"usage\":{\"total_tokens\":15}}\n\n"
		done  = "data: [DONE]\n\n"
	)
	in := f1 + f2 + usage + done
	want := f1 + f2 + done // 仅去掉 usage 帧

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

// TestStripWriter_CRLF：兼容 \r\n\r\n 事件边界。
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

// TestStripWriter_KeepsNonUsage：不含 usage 帧时全量透传、一字节不差。
func TestStripWriter_KeepsNonUsage(t *testing.T) {
	in := "data: {\"choices\":[{\"delta\":{\"content\":\"hi\"}}]}\n\n" + "data: [DONE]\n\n"
	rec := httptest.NewRecorder()
	sw := newUsageStripWriter(rec, rec)
	writeInChunks(sw, in, 4)
	sw.finish()
	if got := rec.Body.String(); got != in {
		t.Errorf("无 usage 帧应全量透传: got %q want %q", got, in)
	}
}

// TestStripWriter_FinishDropsTrailingUsage：末尾未以空行收尾的 usage 帧，finish 时也剥离。
func TestStripWriter_FinishDropsTrailingUsage(t *testing.T) {
	f1 := "data: {\"choices\":[{\"delta\":{\"content\":\"hi\"}}]}\n\n"
	trailingUsage := "data: {\"choices\":[],\"usage\":{\"total_tokens\":9}}\n" // 无收尾空行
	rec := httptest.NewRecorder()
	sw := newUsageStripWriter(rec, rec)
	writeInChunks(sw, f1+trailingUsage, 6)
	sw.finish()
	if got := rec.Body.String(); got != f1 {
		t.Errorf("末尾未收尾 usage 帧应被剥离: got %q want %q", got, f1)
	}
}
