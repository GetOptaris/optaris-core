package proxy

import (
	"context"
	"io"
	"net/http"
	"time"

	"github.com/getoptaris/optaris-core/usage"
)

// attemptNonStream 处理非流式尝试：等完整 body（响应超时 + LimitReader 限到非流式响应体上限）
// → 解析校验「预期成功结构」→ 校验通过才透传给用户。非流式拿到完整 body 前不输出给用户，
// 永远可安全重试（Committed 恒 false）。
func attemptNonStream(ctx context.Context, w http.ResponseWriter, in Input) (res AttemptResult) {
	// 抓包（仅 in.Capture 开启）：命名返回值 + defer 收口，覆盖所有 return 路径。
	var ac *AttemptCapture
	if in.Capture {
		ac = &AttemptCapture{}
		defer func() { res.Capture = ac }()
	}

	reqCtx, cancel := context.WithCancel(ctx)
	defer cancel()

	req, err := buildUpstreamRequest(reqCtx, in, in.Body)
	if err != nil {
		res.FailClass, res.RawErr = failTransport, trunc(err.Error())
		return res
	}
	if ac != nil {
		ac.UpstreamURL = req.URL.String()
		ac.ReqHeaders = req.Header.Clone()
		ac.ReqBody = in.Body
	}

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
			// 抓包：读完整错误体（受响应上限截断），RawErr 仍截 2KB。
			b, _ := io.ReadAll(io.LimitReader(resp.Body, in.Settings.MaxResponseBodyBytes+1))
			if int64(len(b)) > in.Settings.MaxResponseBodyBytes {
				b = b[:in.Settings.MaxResponseBodyBytes]
				ac.RespBodyTruncated = true
			}
			ac.RespBody = b
			res.FailClass, res.RawErr = failStatus, snippet(b)
		} else {
			res.FailClass, res.RawErr = failStatus, readErrSnippet(resp.Body)
		}
		return res
	}

	// 必须用 LimitReader 限到上限+1：读到超过上限即判失败（避免超大响应打爆内存）。这与请求体
	// 超限的 413 不同——413 拒绝用户请求；这里是上游响应异常，按上游失败计入成功率、可重试 / 换上游。
	limit := in.Settings.MaxResponseBodyBytes
	type readRes struct {
		body []byte
		err  error
	}
	done := make(chan readRes, 1) // 缓冲 1：超时 / 取消提前返回后 goroutine 仍能送完即退、不泄漏
	go func() {
		b, rerr := io.ReadAll(io.LimitReader(resp.Body, limit+1))
		done <- readRes{body: b, err: rerr}
	}()

	select {
	case <-ctx.Done():
		res.ClientCanceled = true
		return res
	case <-time.After(time.Duration(in.Settings.NonStreamTimeout)):
		res.FailClass, res.RawErr = failNonStreamTO, "非流式响应超时"
		return res
	case rr := <-done:
		if rr.err != nil {
			if ctx.Err() != nil {
				res.ClientCanceled = true
				return res
			}
			res.FailClass, res.RawErr = failTransport, trunc(rr.err.Error())
			return res
		}
		if int64(len(rr.body)) > limit {
			res.FailClass, res.RawErr = failOversize, "上游响应体超过非流式上限"
			return res
		}
		if ac != nil {
			ac.RespBody = rr.body // 完整响应体（成功 / bad_body 都记，便于排查）
		}
		if !validateNonStream(in.Format, rr.body) {
			res.FailClass, res.RawErr = failBadBody, snippet(rr.body)
			return res
		}
		// 归一化 usage 取自完整 body 顶层（非流式不产生首 token / 输出速度样本）。
		res.Usage = usage.ExtractNonStream(in.Format, rr.body)
		// 校验通过 → 透传。不手动设 Content-Length（手里是解压后明文，交 net/http 自动决定）。
		copyRespHeaders(w, resp, in.ReqID)
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write(rr.body)
		res.Success = true
		return res
	}
}
