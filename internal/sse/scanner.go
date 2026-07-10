// Package sse 把四种上游格式（OpenAI Chat / OpenAI Responses / Claude / Gemini）的
// 流式响应分帧并分类，是网关「按协议判定成败」的原子地基。
//
// 它是**纯函数 / 纯解析**：不发网络请求、不接代理。两个职责：
//   - Scanner：增量喂入字节、吐出原始 SSE 帧（处理跨 TCP 包的半截帧、多行 data）。
//   - Classifier：按 model.Format 分派四实现，对每帧产出统一判定（忽略 / 开始事件 /
//     含内容 / 首个含内容 / 结束事件 + usage 定位）。
//
// 下游复用（解析器是唯一的事件判定来源）：路由用「首个含内容事件」计首 token 时间、
// 代理用「开始事件」做提交线与失败判定、usage 提取用 Usage 取归一化 token。判定只在本包
// 产出一次，避免「提交点 vs 首 token 计时点」语义在多处漂移。
package sse

import (
	"bytes"
	"strings"
)

// Frame 是一条完整的 SSE 事件。Event 为 `event:` 字段值（OpenAI Chat / Gemini 这类
// 「纯 data」流为空串）；Data 为该事件所有 `data:` 行用 "\n" 连接后的内容。
type Frame struct {
	Event string
	Data  string
}

// Scanner 把上游原生 SSE/分块字节流增量分帧。零值可用。
//
// 非并发安全：每个流配一个 Scanner、串行喂入（一个流天然由单个 goroutine 转发）。
type Scanner struct {
	pending []byte   // 尚未以 \n 收尾的残行，留到下次 Feed 续接（解决半截帧）
	event   string   // 当前事件累积的 event 字段
	data    []string // 当前事件累积的 data 行
	sawData bool     // 当前块是否出现过 data 行（决定空行是否派发）
}

// Feed 喂入一段新字节，返回本次能完整切出的所有帧。未以空行收尾的残余留在内部缓冲，
// 等下次 Feed 续接。
func (s *Scanner) Feed(p []byte) []Frame {
	var frames []Frame
	s.pending = append(s.pending, p...)
	for {
		i := bytes.IndexByte(s.pending, '\n')
		if i < 0 {
			break // 余下是半截行，留到下次
		}
		line := s.pending[:i]
		s.pending = s.pending[i+1:]
		if f, ok := s.consume(line); ok {
			frames = append(frames, f)
		}
	}
	return frames
}

// Flush 在流结束时吐出末尾「未以空行收尾」的半帧（仅当已累积过 data）。
//
// 它**绝不合成结束事件**：漏 [DONE] / message_stop / finishReason 的流，Flush 后仍
// 表现为「没有任何帧 IsEnd」，供代理判定为提交后失败。
func (s *Scanner) Flush() []Frame {
	var frames []Frame
	if len(s.pending) > 0 {
		// 末尾残行按字段行解析；若它恰好是空行（如 \r 结尾的截断流）会就地派发一帧，须接住。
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

// consume 处理一行（已按 \n 切分、未去 \r）。空行触发派发，字段行累积到当前事件。
func (s *Scanner) consume(raw []byte) (Frame, bool) {
	// 去尾部 \r，兼容 \r\n 行尾。
	if n := len(raw); n > 0 && raw[n-1] == '\r' {
		raw = raw[:n-1]
	}
	if len(raw) == 0 {
		return s.dispatch()
	}
	if raw[0] == ':' {
		return Frame{}, false // 注释行
	}
	field, value := splitField(raw)
	switch field {
	case "event":
		s.event = value
	case "data":
		s.data = append(s.data, value)
		s.sawData = true
	}
	// id / retry / 无冒号行：忽略。
	return Frame{}, false
}

// dispatch 在空行处派发当前累积的事件并重置累加器。仅当本块至少出现过一个 data 行
// 才产帧（符合 SSE：data 缓冲为空不派发 message）——注释块 / 纯 keep-alive 不产帧。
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

// splitField 把一行 SSE 字段拆成 field / value：取首个冒号前为 field，冒号后一个前导
// 空格剥掉。无冒号时整行为 field、value 空（SSE 规范）。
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
