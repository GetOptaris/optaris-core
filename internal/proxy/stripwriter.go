package proxy

import (
	"bytes"
	"net/http"

	"github.com/getoptaris/optaris-core/usage"
)

// usageStripWriter 包裹 http.ResponseWriter，在写给用户的 SSE 流里剥离 OpenAI Chat 因
// stream_options.include_usage 注入而多出的 usage chunk（仅当用户原本没要 usage 时启用）。
//
// 它按 SSE 事件边界（空行，兼容 \n\n 与 \r\n\r\n）切分流过的字节：完整事件**原样**透传给
// 底层（字节级、非重新序列化 → 其余内容「数值不改、原样透传」），唯独命中的 usage-only 事件
// 整段（连同其分隔空行）丢弃；半截事件留缓冲等后续 Write/Flush 续接。
//
// usage 的**提取**走的是 attempt_stream 喂给 sse.Scanner 的原始字节（未经本层），与本层的
// **剥离**两条路径分离——故即便对用户剥掉了 usage chunk，统计仍能拿到 usage。
type usageStripWriter struct {
	http.ResponseWriter
	flusher http.Flusher
	buf     []byte
}

// newUsageStripWriter 包裹 w（须已确认支持 Flusher）。仅 OpenAI Chat 流式剥离场景构造。
func newUsageStripWriter(w http.ResponseWriter, f http.Flusher) *usageStripWriter {
	return &usageStripWriter{ResponseWriter: w, flusher: f}
}

// Write 缓冲入参并尽可能切出完整事件转发（usage-only 事件丢弃）。返回 len(p) 以契合
// io.Writer 语义（上游字节已被本层接管，未透传的属正常剥离而非写失败）。
func (s *usageStripWriter) Write(p []byte) (int, error) {
	s.buf = append(s.buf, p...)
	if err := s.drain(); err != nil {
		return 0, err
	}
	return len(p), nil
}

// Flush 转发已切出的完整事件后下刷底层（残半截事件继续留缓冲）。
func (s *usageStripWriter) Flush() {
	_ = s.drain()
	s.flusher.Flush()
}

// finish 在流结束时处理缓冲里最后一段「未以空行收尾」的事件：usage-only 则丢弃、否则原样
// 透传（兜底：标准 OpenAI 流以 `data: [DONE]\n\n` 收尾，此时缓冲已空、本函数为 no-op）。
// 仅应在已提交后调用（提交前不得触碰底层 writer，否则会写出隐式 200 头破坏重试）。
func (s *usageStripWriter) finish() {
	if len(s.buf) > 0 {
		if !chatEventIsUsageOnly(s.buf) {
			_, _ = s.ResponseWriter.Write(s.buf)
		}
		s.buf = nil
	}
	s.flusher.Flush()
}

// drain 反复从缓冲头部切出「完整事件」（以空行收尾）并转发 / 丢弃，直到不足一个完整事件。
func (s *usageStripWriter) drain() error {
	for {
		n := eventBoundary(s.buf)
		if n < 0 {
			return nil
		}
		ev := s.buf[:n]
		s.buf = s.buf[n:]
		if chatEventIsUsageOnly(ev) {
			continue // 丢弃整段（含分隔空行）
		}
		if _, err := s.ResponseWriter.Write(ev); err != nil {
			return err
		}
	}
}

// eventBoundary 返回 buf 中第一个完整 SSE 事件的结束位置（即首个空行之后的下标）；不足一个
// 完整事件 → -1。一个事件 = 若干字段行 + 一个空行。兼容 \n 与 \r\n 行尾。
func eventBoundary(buf []byte) int {
	i := 0
	for {
		j := bytes.IndexByte(buf[i:], '\n')
		if j < 0 {
			return -1 // 无完整行 → 无完整事件
		}
		lineEnd := i + j
		line := buf[i:lineEnd]
		if len(line) > 0 && line[len(line)-1] == '\r' {
			line = line[:len(line)-1]
		}
		i = lineEnd + 1 // 跨过 '\n'
		if len(line) == 0 {
			return i // 空行：事件到此（含空行）结束
		}
	}
}

// chatEventIsUsageOnly 抽出一段 SSE 事件原始字节里的 data 负载（多行 data 以 \n 连接），
// 判定它是否「应剥离的 OpenAI Chat usage chunk」。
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
