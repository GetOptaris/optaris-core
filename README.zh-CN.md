# optaris-core

[English](README.md) · [简体中文](README.zh-CN.md)

一个**纯转发的 LLM API 路由引擎**，以可嵌入的 **Go 库**形式发布——没有 `main`，没有服务器二进制。你把它的 `http.Handler` 挂到自己的 mux 上，用自己的鉴权中间件包一层，它就会把每个请求路由到最优上游，并负责故障转移、会话亲和以及完整的生命周期可观测性。

```
模块路径：github.com/getoptaris/optaris-core   ·   Go 1.26
```

## 它是什么

`optaris-core` 只做 LLM 网关的**数据面**，仅此而已。它接收四种入站 API 格式（OpenAI Chat、OpenAI Responses、Claude、Gemini）的请求，挑选一个上游渠道，逐字节转发请求，出错时重试与故障转移，并把请求生命周期的每个阶段回传给你。

它刻意**不**处理存储、鉴权、租户和计费——这些都归你。三条纪律划定了这条边界：

- **零存储**——引擎只持有一份内存中的配置快照，通过 `New` / `LoadConfig` 载入，通过 `Snapshot` 读回。持久化（sqlite / redis / 文件 / 不存）完全是你的事，引擎在请求路径上从不碰磁盘。
- **零鉴权 / 零租户**——引擎不认识 API Key，也不认识"用户"。请求路由到哪个 group，由你在**每个请求**里通过 `RouteContext` 注入。"是谁在消费"完全活在你这一侧，通过可选的 `RequestID` 关联回来。
- **纯可观测**——请求生命周期的每个阶段都通过 `OnEvent` **同步**浮现（含可选的原始抓包）。引擎自身不落任何盘。

## 特性

- **四种入站格式，一条流水线**——OpenAI Chat / OpenAI Responses / Claude / Gemini，每种一个 `http.Handler`，共用同一套转发内核。
- **加权路由**——一个落在 `(0,1]` 的四指标、按比例归一化的评分：价格（静态）+ 成功率 + 首 token 延迟 + 输出速度（动态，按 `(渠道, 模型)` 维度测量）。同分用 ε-greedy 随机打破。
- **故障转移**——同一上游内按次重试，然后冷却并切换到下一个候选，整体还有一个时间预算。
- **提交线（commit line）**——对流式请求，收到上游首个事件**之前**的失败对客户端不可见、可自由重试；**提交之后** `200` 就锁定了，中途失败会以符合格式的"流内错误"写出。
- **会话亲和**——可选地把一个会话粘到同一个上游，以最大化 prompt 缓存命中（一种成本优化），没有会话时自动降级。
- **配置热重载**——`LoadConfig` 原子替换整份快照；新请求立即生效，在途请求仍用旧快照。
- **生命周期事件**——每个阶段都有同步的 `OnEvent` 回调，外加每个请求**恰好一次**的 `Completed`（天然的"一请求一汇总"挂载点），并可附带全链路诊断抓包。

## 安装

```bash
go get github.com/getoptaris/optaris-core
```

需要 Go 1.26+。

## 快速开始

mux 和鉴权中间件由你来提供，handler 由引擎提供。唯一的接线约定：你的中间件必须通过 `WithRoute` 往请求上下文里注入一个 `RouteContext`。

```go
package main

import (
	"net/http"

	optaris "github.com/getoptaris/optaris-core"
	"github.com/getoptaris/optaris-core/model"
	"github.com/getoptaris/optaris-core/settings"
)

func main() {
	cfg := optaris.Config{
		Channels: []model.Channel{{
			ID:      "ch_openai",              // id 由你生成（ch_ 前缀）
			Name:    "OpenAI",                 // 仅用于展示
			BaseURL: "https://api.openai.com", // 上游 base（位于 /v1、/v1beta 之前）
			APIKey:  "sk-upstream-secret",     // 上游凭证，转发时换入
			Models:  []string{"gpt-4o"},       // 该渠道支持的模型（精确匹配）
			Enabled: true,
			// AllowedClients: []string{"claude_code"}, // 可选：把该渠道限定给特定客户端类型（为空 = 全部放行）
		}},
		Groups: []model.Group{{
			ID:         "grp_default",
			Name:       "default",
			ChannelIDs: []string{"ch_openai"},
		}},
		Settings: settings.Default(),
	}

	eng := optaris.New(cfg)

	// 订阅生命周期。回调在请求 goroutine 中【同步】执行——务必保持非阻塞
	// （入队后立即返回）。
	eng.OnEvent(func(ev optaris.Event) {
		if ev.Phase == optaris.PhaseCompleted {
			// 在你这一侧落库计费 / 日志，用 ev.ReqID 关联。
			// ev.Usage（成功时非 nil）带有归一化后的 token 计数。
		}
	})

	mux := http.NewServeMux()
	mux.Handle("POST /v1/chat/completions", auth(eng.OpenAIChatHandler()))
	mux.Handle("POST /v1/responses", auth(eng.OpenAIResponsesHandler()))
	mux.Handle("POST /v1/messages", auth(eng.ClaudeHandler()))
	mux.Handle("POST /v1beta/models/{modelAndMethod}", auth(eng.GeminiHandler()))

	_ = http.ListenAndServe(":8080", mux)
}

// auth 是【你的】中间件。用你自己的存储校验调用方，决定请求路由到哪个 group，
// 然后注入引擎要读的 RouteContext。缺少路由上下文或 GroupID 为空属于接线错误，
// 会 fail-loud（大声报错），而非客户端错误。
func auth(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		// ... 校验调用方的 API Key、查配额等 ...
		rc := optaris.RouteContext{
			GroupID:   "grp_default", // 该调用方对应的 group
			RequestID: "",            // 可选；留空则引擎自动生成
			SessionID: "",            // 可选；留空则引擎按格式自行提取
		}
		r = r.WithContext(optaris.WithRoute(r.Context(), rc))
		next.ServeHTTP(w, r)
	})
}
```

## 核心概念

### Config：groups、channels、settings

`Config` 就是引擎的全部世界——它在内存里持有的那份完整快照。

- **`model.Channel`**——一个上游。自带 `BaseURL` + `APIKey`（转发时换入的凭证）、它支持的 `Models` 列表（**精确字符串匹配**）、一个 `PriceWeight`、`Enabled` 开关，以及可选的 `AllowedClients` 允许列表（为空 = 所有客户端；非空 = 仅列出的客户端类型可用该渠道，见[路由是怎么工作的](#路由是怎么工作的)）。id 由使用方生成（`ch_` 前缀），引擎从不铸造 id。
- **`model.Group`**——一组渠道（`ChannelIDs`）。一个请求恰好路由到一个 group；候选就是这个 group 里支持所请求模型的那些渠道。
- **`settings.Settings`**——全局可调项：路由权重、ε、统计窗口、重试次数 `N` + 客户端规则、冷却时长、请求体大小上限、五个超时、会话亲和开关、抓包开关。客户端规则会把请求的 User-Agent 归类成一个具名的客户端类型，它同时驱动每个请求的重试次数 `N` 和每个渠道的 `AllowedClients` 过滤。渠道 `AllowedClients` 里的每个名字都必须与某条规则的 `Name` 精确一致；对不上的名字（拼错，或早于 `Name` 字段的旧客户端规则）会让该渠道对所有客户端都不可达。`settings.Default()` 给你一套合理的基线。它的 JSON tag（snake_case）就是对外的配置契约，可以直接序列化进你自己的存储。

配置对引擎而言是只读的。持久化归你：从你的存储读配置，用 `New` 或 `LoadConfig` 载入；配置变更时先保存，再把新 `Config` 载入。`Snapshot()` 把当前配置读回来。

### RouteContext：单请求注入

这是取代传统网关 token 机制的那道接缝。在你的中间件里——完成鉴权、查库、算配额之后——你构造一个 `RouteContext` 并用 `WithRoute` 注入。引擎的 handler 用 `RouteFrom` 读出来。

| 字段 | 必填 | 含义 |
| --- | --- | --- |
| `GroupID` | ✅ | 路由到哪个 group。为空 / 不存在 → fail-loud，返回符合格式的错误。 |
| `RequestID` | — | 你自己的关联 id，原样回显为 `Event.ReqID`。留空则引擎生成一个。 |
| `SessionID` | — | 会话亲和的键。留空则引擎按格式自行提取（见 Hooks）。 |

### Handlers 与格式

四个数据面入口，各是一个 `http.Handler`，内部共用同一条 `serve` 流水线：

| 格式 | Handler | 建议挂载路径 |
| --- | --- | --- |
| `openai_chat` | `OpenAIChatHandler()` | `POST /v1/chat/completions` |
| `openai_responses` | `OpenAIResponsesHandler()` | `POST /v1/responses` |
| `claude` | `ClaudeHandler()` | `POST /v1/messages` |
| `gemini` | `GeminiHandler()` | `POST /v1beta/models/{modelAndMethod}` |

格式**只驱动协议适配**——鉴权头位置、Gemini 查询参数、响应校验、usage 提取。它**不是**路由输入：路由纯粹按模型选渠道。格式与上游不匹配会表现为一次转发失败并触发故障转移，而不是一个路由过滤条件。

### 生命周期事件

`OnEvent(fn func(Event))` 注册一个订阅者，在请求 goroutine 中**同步**调用（引擎会 recover panic；回调请保持非阻塞）。一个请求的典型序列：

```
Received → (AttemptStart → [FirstToken] → [Committed] → AttemptEnd → [Failover])* → Completed
```

`Completed` 对**每个请求恰好触发一次**——包括预检拒绝——且在响应完全写完之后触发。如果你只关心"一请求一汇总"（计费、日志），只订阅 `Completed` 即可；其它阶段用于实时追踪。`Event` 携带请求级字段（`ReqID`、`GroupID`、`Model`、`Stream`）、尝试级字段（`ChannelID`、`Attempt`）、结果（`Outcome`、`HTTPStatus`、`Usage`）以及可选的诊断 `Capture`。

## 路由是怎么工作的

对每个请求，`selectNext` 跑一条纯决策链（`internal/router` 全是可单测的纯逻辑）：

1. **候选（Candidates）**——group 里支持所请求模型（精确匹配）、已启用、放行该请求客户端类型（渠道的 `AllowedClients`，由 User-Agent 经客户端规则归类；为空 = 所有客户端）、且未处于冷却/失败的渠道。
2. **会话亲和短路**——若亲和开启且该会话仍绑定在某个候选上，直接复用（跳过评分）。把会话粘到同一上游可最大化 prompt 缓存命中。
3. **评分（Score）**——由四个按比例归一化的指标算出落在 `(0,1]` 的加权分：价格（静态，越低越好）+ 成功率 + 首 token 延迟 + 输出速度（动态，按 `(渠道, 模型)`）。非流式退化为价格 + 成功率。冷启动指标按最优计分，不会扭曲归一化。
4. **选择（Select）**——取最大值；与之相差在 `ScoreEpsilon` 之内的算平局，用注入的随机源打破（ε-greedy）。

**冷却**是按 `(渠道, 模型)`，不是按渠道。`selectNext` 有一条恢复路径：如果排除"冷却 + 失败"后没有候选，但只排除"失败"就有，它会清掉那些冷却再重试——渠道绝不会仅因冷却就被永久丢弃。

## 故障转移与提交线

引擎的核心（`serve.go`）：选一个上游 → 在它上面最多尝试 `N+1` 次 → 全失败 → 冷却该 `(渠道, 模型)` 并切换上游 → 耗尽或整体预算超时后聚合返回 `502`。`N` 按请求从 User-Agent 经客户端规则解析而来（例如 Claude Code / Codex 默认 `N=0`）。

对**流式**请求，每次尝试都在**提交线**处一分为二——即上游 start 事件到达的那一刻：

- **提交前**——字节被缓冲，不转发。此处的失败对客户端不可见：可自由重试或换上游。由 **T1** 超时守护。
- **提交时**——写出 `200` 头，冲刷缓冲，锁定这个上游，触发 `Committed`。
- **提交后**——不再重试。中途失败会以**符合格式的流内错误**写在已提交的 `200` 上，随后终止流（结局 `failed`，但 HTTP 状态码仍是 `200`）。由 **T2** 空闲超时以及 **MaxStreamDuration** 硬性上限共同守护。

非流式永不在中途提交。一次"已提交但失败"的流式尝试是终态——它会跳出重试循环。

## 超时

五个各不相同的超时，全在 `settings.Settings` 里（T3 走可注入的时钟；代理层的流式/响应超时使用真实墙钟）：

| 配置项 | 作用范围 |
| --- | --- |
| `T1FirstEventTimeout` | 流式、提交前：等待 start 事件。 |
| `T2IdleTimeout` | 流式、提交后：上游字节之间的最大间隔。**任何**上游字节（含 Claude `ping`）都会重置它——纯粹的 socket 活性探测，所以一个只吐 ping 的长思考模型不会被杀掉。 |
| `MaxStreamDuration` | 流式、提交后：对整条已提交流的硬性墙钟上限，提交时武装、永不重置。与 T3 不同，它**会**打断进行中的已提交尝试（在 `200` 上写一条流内错误）。`0` 表示关闭。 |
| `T3FailoverTimeout` | 整体故障转移预算。**软**超时——仅在切换上游的边界处检查，绝不打断进行中的尝试。 |
| `NonStreamTimeout` | 等待完整的非流式响应体。 |

## Options

`New(cfg, ...Option)` 接受几个可选接缝，都带有内置默认值：

- **`WithClock(now func() time.Time)`**——注入时钟（默认 `time.Now`）。主要给测试用假时钟驱动 T1/T2/T3、冷却和统计窗口。
- **`WithHooks(Hooks)`**——覆盖可选行为。目前 `Hooks.ExtractSession` 让你覆盖按格式的会话 id 提取逻辑（默认：OpenAI 读 `session_id`/`session-id` 头，Claude 读请求体的 `metadata.user_id`，Gemini 没有）。仅在 `RouteContext.SessionID` 为空时调用。
- **`WithAffinityStore(affinity.Store)`**——注入自定义的会话亲和账本（默认为进程内内存实现）。为多实例共享（Redis 等）预留，替换实现即可，不动路由逻辑。

## 可观测性与抓包

除了阶段事件，引擎还能通过 `Completed` 事件的 `Capture` 字段，把一次请求的**全链路原始内容**交给你：用户→网关的请求、每次网关→上游的尝试及其响应，以及足以重建"返回给用户的内容"的一组标志位。鉴权头会被脱敏，请求/响应体是明文。抓包默认关闭（`CaptureEnabled`），范围由 `CaptureMode`（`failed_only` / `all`）界定，引擎自身不设保留上限——留不留由你的订阅者决定。

## 包结构

根包 `optaris` 是**公共 API**；`internal/*` 下的一切都是实现，使用方无法导入。

- **`optaris`**（根）——`Engine`、`Config`、`RouteContext` / `WithRoute` / `RouteFrom`、`Event` / `Phase` / `CaptureData`、`Hooks`、各个 `Option`。`serve.go` 是编排者。
- **`model`**——零依赖的领域内核：`Channel`、`Group`、`Format`。
- **`settings`**——全局设置 + `Default()`；JSON tag 是对外配置契约。
- **`usage`**——把四种上游各异的 token usage 形态归一化为 `Normalized`。
- **`internal/*`**——快照缓存、转发代理、SSE 分帧、滑动窗口统计 + 冷却、路由决策、错误信封、亲和账本、id 生成。

## 开发

没有 Makefile，没有 linter 配置，没有 CI——就用原生 `go` 工具链：

```bash
go build ./...                              # 全量构建
go test ./...                               # 跑所有测试
go test -race ./...                         # 竞态检测器（并发密集的代码）
go test ./internal/router/                  # 单个包
go test ./internal/router/ -run TestScore   # 单个测试（正则匹配）
go vet ./...                                # vet
gofmt -l .                                  # 列出未格式化的文件（必须为空）
```

黑盒测试脚手架（`harness_test.go`，包 `optaris_test`）完全以一个真实使用方的方式驱动引擎——`New` + 四个 handler + 一个注入 `RouteContext` 的中间件 + 一个可配置的 mock 上游——既验证行为，也验证公共 API 对真实嵌入者是否够用。
