package proxy

import (
	"context"
	"io"
	"net/http"
	"time"

	"github.com/getoptaris/optaris-core/internal/aierr"
	"github.com/getoptaris/optaris-core/internal/sse"
	"github.com/getoptaris/optaris-core/model"
	"github.com/getoptaris/optaris-core/usage"
)

// readMsg 是 reader goroutine 送给主循环的一段读取结果：data 为新读到的原始字节（拷贝），
// err 非 nil 表示流结束 / 读错误（含 io.EOF）。
type readMsg struct {
	data []byte
	err  error
}

// attemptStream 处理流式尝试：提交线 + T1/T2 + 原样转发 + 提交后失败写流内错误。
//
// 提交线：收到「开始事件」前缓冲、不转发给用户，此阶段失败可
// 重试 / 换上游（用户无感）；收到开始事件即提交（写响应头 + 开始刷给用户、锁定上游）；提交后
// 再失败不再重试，直接以格式内错误终止用户的流。
func attemptStream(ctx context.Context, w http.ResponseWriter, in Input) (res AttemptResult) {
	// 抓包（仅 in.Capture 开启）：capBody 累计上游原始响应字节（提交前缓冲 + 提交后全部 chunk，
	// 未经 usageStripWriter 剥离，正是 C 所需），经 defer 赋给 ac.RespBody。capBody 只在主循环
	// goroutine append，与 reader goroutine 无共享写，故无竞态。
	var ac *AttemptCapture
	var capBody []byte
	if in.Capture {
		ac = &AttemptCapture{}
		defer func() { ac.RespBody = capBody; res.Capture = ac }()
	}

	// 子 ctx：超时 / 正常结束时 cancel() 取消对上游的请求、解阻塞 reader goroutine；父 ctx
	// （用户）不被我们取消，故 ctx.Err() 只反映客户端断连。
	reqCtx, cancel := context.WithCancel(ctx)
	defer cancel()

	// OpenAI Chat 流式：为统计确保 include_usage=true（现算转发 body，不覆盖 in.Body 缓冲）。
	// 用户原本没要 usage（strip）时，出流要剥离因注入而多出的 usage chunk。其它格式转发
	// body == in.Body、不剥离。
	fwdBody := in.Body
	strip := false
	if in.Format == model.FormatOpenAIChat {
		var userAsked bool
		fwdBody, userAsked = usage.InjectChatStreamIncludeUsage(in.Body)
		strip = !userAsked
	}

	req, err := buildUpstreamRequest(reqCtx, in, fwdBody)
	if err != nil {
		res.FailClass, res.RawErr = failTransport, trunc(err.Error())
		return res
	}
	if ac != nil {
		ac.UpstreamURL = req.URL.String()
		ac.ReqHeaders = req.Header.Clone()
		ac.ReqBody = fwdBody // 实际发出的 body（OpenAI Chat 流式为注入 include_usage 后的）
	}

	sentAt := time.Now()
	resp, err := sharedClient.Do(req)
	if err != nil {
		if ctx.Err() != nil {
			res.ClientCanceled = true
		} else {
			res.FailClass, res.RawErr = failTransport, trunc(err.Error())
		}
		return res
	}
	defer resp.Body.Close()
	if ac != nil {
		ac.RespStatus = resp.StatusCode
		ac.RespHeaders = resp.Header.Clone()
	}

	if resp.StatusCode != http.StatusOK {
		if ac != nil {
			// reader goroutine 尚未启动，直接读 resp.Body 安全：读完整错误体（受响应上限截断）。
			b, _ := io.ReadAll(io.LimitReader(resp.Body, in.Settings.MaxResponseBodyBytes+1))
			if int64(len(b)) > in.Settings.MaxResponseBodyBytes {
				b = b[:in.Settings.MaxResponseBodyBytes]
				ac.RespBodyTruncated = true
			}
			capBody = b // 经 defer 赋给 ac.RespBody
			res.FailClass, res.RawErr = failStatus, snippet(b)
		} else {
			res.FailClass, res.RawErr = failStatus, readErrSnippet(resp.Body)
		}
		return res
	}

	// reader goroutine：阻塞读 resp.Body，把 chunk 拷贝送 channel；流结束送 {err}。送通道时
	// select reqCtx.Done() 兜底，避免主循环已返回后 goroutine 永久阻塞（泄漏）。
	msgs := make(chan readMsg)
	go func() {
		buf := make([]byte, 32*1024)
		for {
			n, rerr := resp.Body.Read(buf)
			if n > 0 {
				cp := make([]byte, n)
				copy(cp, buf[:n])
				select {
				case msgs <- readMsg{data: cp}:
				case <-reqCtx.Done():
					return
				}
			}
			if rerr != nil {
				select {
				case msgs <- readMsg{err: rerr}:
				case <-reqCtx.Done():
				}
				return
			}
		}
	}()

	flusher, hasFlusher := w.(http.Flusher)
	// 剥离场景：用支持 Flusher 的剥离 writer 包裹 w，commit / 转发对 w 的写都经它过滤。
	// Flusher 不支持时不包裹（commit 仍按 failNoFlusher 走，行为不变）。
	var sw *usageStripWriter
	if strip && hasFlusher {
		sw = newUsageStripWriter(w, flusher)
		w = sw
		flusher = sw
	}
	// 提交后流结束时，把剥离 writer 缓冲里最后一段未收尾事件下刷（仅已提交才触碰底层 writer）。
	defer func() {
		if sw != nil && res.Committed {
			sw.finish()
		}
	}()

	scanner := &sse.Scanner{}
	classifier := sse.ClassifierFor(in.Format)
	state := sse.NewParseState()
	acc := usage.NewAccumulator(in.Format) // 逐帧累积上游 usage（取自原始字节，未经剥离）

	var rawBuf []byte  // 提交前缓冲的原始字节（提交时整段刷出）
	var t2 *time.Timer // 提交后才创建：相邻事件最大间隔
	endSeen := false   // 是否见过结束事件
	t1 := time.NewTimer(time.Duration(in.Settings.T1FirstEventTimeout))
	defer t1.Stop()
	defer func() {
		if t2 != nil {
			t2.Stop()
		}
	}()

	// commit 执行提交：写响应头 + 200，把缓冲的原始字节整段刷出，启动 T2。返回 false 表示
	// ResponseWriter 不支持 Flusher（按 502 失败处理，此前未写任何响应头）。
	commit := func() bool {
		if !hasFlusher {
			res.FailClass, res.RawErr = failNoFlusher, "ResponseWriter 不支持 http.Flusher"
			return false
		}
		copyRespHeaders(w, resp, in.ReqID)
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write(rawBuf)
		flusher.Flush()
		res.Committed = true
		res.StrippedUsage = strip // 提交成功 + strip：最终响应体会剥离注入的 usage chunk（D 标记）
		t2 = time.NewTimer(time.Duration(in.Settings.T2IdleTimeout))
		if in.OnCommitted != nil {
			in.OnCommitted()
		}
		return true
	}

	// classify 处理一批帧：提交线判定、计时、结束标记。返回 true 表示已判定终止（res 已填）。
	classify := func(frames []sse.Frame, now time.Time) (done bool) {
		for _, f := range frames {
			cl := classifier.Classify(f, state)
			if cl.Ignore {
				continue // ping：不参与判定、不重置 T2
			}
			if cl.Usage != nil {
				acc.Add(cl.Usage) // 累积上游报告的 usage（Claude 合并 message_start/delta）
			}
			if !res.Committed {
				if !cl.IsStart {
					res.FailClass, res.RawErr = failNoStart, "首个事件不是开始事件"
					return true
				}
				if !commit() {
					return true
				}
			} else {
				resetTimer(t2, time.Duration(in.Settings.T2IdleTimeout)) // 非 ping 事件重置 T2
			}
			if cl.IsContent {
				res.LastContentAt = now
				if cl.IsFirstContent {
					res.FirstContentAt = now
					ms := now.Sub(sentAt).Milliseconds()
					res.FirstTokenMs = &ms
					if in.OnFirstToken != nil {
						in.OnFirstToken(ms)
					}
				}
			}
			if cl.IsEnd {
				endSeen = true
			}
		}
		return false
	}

	for {
		// 提交前用 T1（单次截止、不随 chunk 重置）；提交后用 T2（每来非 ping 事件重置）。
		timeoutC := t1.C
		if res.Committed {
			timeoutC = t2.C
		}
		select {
		case <-ctx.Done():
			res.ClientCanceled = true
			return res
		case <-timeoutC:
			if res.Committed {
				aierr.WriteStream(w, in.Format, "上游流空闲超时")
				res.FailClass, res.RawErr = failStreamBroken, "T2 空闲超时"
				return res
			}
			res.FailClass, res.RawErr = failT1Timeout, "等待开始事件超时"
			return res
		case m := <-msgs:
			now := time.Now()
			if len(m.data) > 0 {
				// 抓包 tee：累计上游原始字节（提交前后全部），只读旁路、不碰转发 / 计时器 / ctx。
				// 超 MaxResponseBodyBytes 截断诊断副本并标记，**不影响转发给用户的完整流**。
				if ac != nil && !ac.RespBodyTruncated {
					if remain := in.Settings.MaxResponseBodyBytes - int64(len(capBody)); remain > 0 {
						take := m.data
						if int64(len(take)) > remain {
							take = take[:remain]
							ac.RespBodyTruncated = true
						}
						capBody = append(capBody, take...)
					} else {
						ac.RespBodyTruncated = true
					}
				}
				if res.Committed {
					// 提交后：原样转发本 chunk。
					_, _ = w.Write(m.data)
					flusher.Flush()
				} else {
					// 提交前：缓冲原始字节，待提交时整段刷出。复用非流式响应体上限做安全阀：
					// 防异常上游在 T1 窗口内无界推送（尤其连续 ping / 无帧边界数据撑爆内存）。
					// 超限按提交前失败处理（可重试 / 换上游，用户无感）。
					rawBuf = append(rawBuf, m.data...)
					if int64(len(rawBuf)) > in.Settings.MaxResponseBodyBytes {
						res.FailClass, res.RawErr = failPreCommitOversize, "提交前缓冲超上限（上游迟迟未发开始事件）"
						return res
					}
				}
				if classify(scanner.Feed(m.data), now) {
					return res
				}
			}
			if m.err != nil {
				// 客户端断连优先：父 ctx 取消导致的读错误不算上游失败（不写流内错误、不喂样本）。
				// 我们只在返回时才 cancel 子 ctx，故运行中出现 ctx.Err() 必是客户端断连。
				if ctx.Err() != nil {
					res.ClientCanceled = true
					return res
				}
				// 流结束：尾帧字节已随上个 chunk 转发，这里只分类（不重复转发）。
				if classify(scanner.Flush(), now) {
					return res
				}
				if res.Committed {
					if endSeen {
						res.Usage = acc.Result() // 仅正常结束才报 usage（缺 usage → nil）
						res.Success = true
						return res
					}
					aierr.WriteStream(w, in.Format, "上游流中途结束（缺结束事件）")
					res.FailClass, res.RawErr = failStreamBroken, streamEndErr(m.err)
					return res
				}
				res.FailClass, res.RawErr = failNoStart, "上游未发送开始事件即结束"
				return res
			}
		}
	}
}

// streamEndErr 把流结束的底层错误转成原始错误文本；正常 EOF（漏结束事件）给出可读说明。
func streamEndErr(err error) string {
	if err == nil || err == io.EOF {
		return "上游连接中断"
	}
	return trunc(err.Error())
}
