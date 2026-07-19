# CLAUDE.md

This file provides guidance to Claude Code (claude.ai/code) when working with code in this repository.

## What this is

`optaris-core` is a **pure-forwarding LLM API routing engine**, shipped as a **Go library** (no `main`, no server binary). The consumer embeds it, mounts its `http.Handler`s on their own mux, wraps them with their own auth middleware, and drives routing per-request. Module path: `github.com/getoptaris/optaris-core`, Go 1.26.

Three disciplines constrain the whole design (see the package doc in `engine.go`):

- **Zero storage** — the engine only holds an in-memory config snapshot, loaded via `New`/`LoadConfig`, read back via `Snapshot`. Persistence (sqlite/redis/file/none) is entirely the consumer's job. The engine never touches disk on the request path.
- **Zero auth / zero tenancy** — the engine knows nothing about API keys or "users". Which group a request routes to is injected by the consumer per-request via `RouteContext`; "who is consuming" lives entirely on the consumer side, correlated back through the optional `RequestID`.
- **Pure observability** — request-lifecycle stages surface synchronously through `OnEvent` (including raw capture); the engine itself persists nothing.

## Commands

```bash
go build ./...                              # build everything
go test ./...                               # run all tests
go test -race ./...                         # run with the race detector (concurrency-heavy code)
go test ./internal/router/                  # test a single package
go test ./internal/router/ -run TestScore   # run a single test (regex match)
go test -v -run TestFailover ./...          # verbose, one test across packages
go vet ./...                                # vet
gofmt -l .                                  # list unformatted files (must be empty)
```

There is no Makefile, no golangci-lint config, and no CI config — use the raw `go` toolchain.

## Request pipeline

Everything funnels through one method: `(*Engine).serve` in `serve.go`. All four format handlers (`handlers.go`) share it. The pipeline:

1. Read `RouteContext` from `r.Context()` (`RouteFrom`). Missing route context or empty `GroupID` → **fail-loud** rejection (this is a wiring bug by the consumer, not a client error).
2. Buffer the request body (`readBuffered`, capped by `MaxRequestBodyBytes`, over-limit → 413). The buffer is replayable across failover attempts.
3. `extract` (`extract.go`) the `model` + `stream` flag. OpenAI/Claude parse them from the JSON body (best-effort; bad JSON leaves model empty → later "no candidates"). Gemini parses `model:method` from the **URL path**, not the body.
4. Validate the group exists in the current snapshot.
5. **Failover orchestration loop** (the heart of `serve`): select an upstream → up to `N+1` attempts on the same upstream → all failed → cool down that `(channel, model)` and switch upstream → aggregate 502 when exhausted or T3 timeout.

A single `requestState` struct threads through the whole request, accumulating fields as it progresses. A `defer e.emitCompleted(st)` guarantees **exactly one** `Completed` event per request (including pre-flight rejections), fired *after* the response is fully written.

## The commit line (most important invariant)

For **streaming**, `attemptStream` (`internal/proxy/attempt_stream.go`) splits every attempt at the **commit line** (the moment the upstream "start event" is received):

- **Before commit**: bytes are buffered, not forwarded. Failures here are invisible to the client — retry or switch upstream freely. Guarded by the **T1** timeout (`T1FirstEventTimeout`).
- **At commit**: write the `200` header, flush the buffered bytes, lock in this upstream. Fires `OnCommitted`.
- **After commit**: no more retries. A mid-stream failure is written as a **format-specific in-stream error** on the already-committed `200` and the stream is terminated (outcome `failed`, but HTTP status stays 200). Guarded by the **T2** idle timeout (`T2IdleTimeout`, reset by any upstream byte, incl. `ping`s) plus the **MaxStreamDuration** post-commit hard cap (a total-duration ceiling that *does* interrupt the committed attempt).

`res.Committed` vs `res.Success` in `AttemptResult` encode this. In the `serve` loop, `res.Committed` (even without success) is a terminal state — it breaks out of the retry loop. Non-streaming (`attempt_nonstream.go`) never commits mid-way (`Committed` is always false).

## Timeouts

Five distinct timeouts, all in `settings.Settings` (T3 rides the injectable clock; the proxy-level stream/response timeouts use real wall-clock time):

- **T1** (`T1FirstEventTimeout`) — streaming, pre-commit: a single budget spanning **request sent → response headers → start event** (armed before `sharedClient.Do`, which blocks until the upstream response headers arrive, then reused by the read loop). Covers the header-wait phase, so a stall after connect but before headers can't hang unbounded.
- **T2** (`T2IdleTimeout`) — streaming, post-commit: max gap between upstream bytes. **Any** upstream byte (including Claude `ping`s) resets it, so it detects a truly idle/dead socket rather than slow generation — a long-thinking model that only emits pings stays alive.
- **MaxStreamDuration** — streaming, post-commit: a hard wall-clock cap on the whole committed stream, armed at commit and never reset. Unlike T3 it **does** interrupt an in-flight committed attempt (writes an in-stream error on the `200`). `0` disables it. Bounds an upstream that stays alive (keeps trickling bytes/pings) but never ends — the case T2 can no longer catch once pings reset it.
- **T3** (`T3FailoverTimeout`) — overall failover budget. A **soft** cap: only checked at upstream-switch boundaries, never interrupts an in-flight attempt.
- **NonStreamTimeout** — non-streaming: a single budget spanning **request sent → response headers → full response body** (same header-wait coverage as T1).

## Routing (pure functions)

`internal/router` is pure decision logic, fully unit-testable with constructed samples (dependencies injected: config snapshot, metrics source, cooldown predicate, random source). The chain, orchestrated by `(*Engine).selectNext` in `serve.go`:

1. `Candidates` — channels in the group that support the requested model (**exact string match**), are enabled, permit the request's client type (`Channel.AllowedClients` — empty allowlist = all clients; the client type is classified from the User-Agent by `settings.Settings.ClassifyClient`, and an unclassified client is excluded from any non-empty allowlist), and not cooled/failed. Routing does **not** filter by request format — format is not a channel config field; a format/upstream mismatch surfaces as a forward failure that triggers failover.
2. **Session affinity short-circuit** — if affinity is enabled and the session is bound to a channel still in the candidate set, reuse it directly (skip scoring). This is a cost optimization: sticking a session to one upstream maximizes prompt-cache hits.
3. `Score` — 4-metric ratio-normalized weighted score in `(0,1]`: price (static, lower better) + success rate / first-token / output-speed (dynamic, per `(channel, model)`). Non-streaming degrades to price + success only. Cold-start / no-sample metrics score as the optimum (1) and don't participate in min/max.
4. `Select` — take the max; anything within `ScoreEpsilon` of it is a tie, broken by injected random pick (ε-greedy).

Cooldown is per `(channel, model)`, not per channel. `selectNext` has a recovery path: if excluding cooled+failed leaves no candidates but excluding only *failed* does, it clears those cooldowns and retries — a channel is never permanently lost to cooldown alone.

## Package layout & dependency direction

Root package `optaris` is the **public API**; `internal/*` is implementation and cannot be imported by consumers.

- **Root (`optaris`)** — `Engine`, `Config`, `RouteContext`/`WithRoute`/`RouteFrom`, `Event`/`Phase`/`CaptureData`, `Hooks`, `Option`s (`WithClock`/`WithHooks`/`WithAffinityStore`). `serve.go` is the orchestrator; `emit.go` fans events out to subscribers; `redact.go` masks auth headers/URL keys in capture output.
- **`model`** — zero-dependency domain kernel (`Channel`, `Group`, `Format`). IDs are consumer-generated (`ch_`/`grp_` prefixes); the engine never mints IDs. Names are display-only; all references are by ID.
- **`settings`** — global settings snapshot + built-in `Default()`s. Its JSON tags are the external config contract (snake_case, `Duration` for time fields).
- **`usage`** — normalizes the 4 upstreams' divergent token-usage shapes into `Normalized`; also handles OpenAI-Chat `include_usage` injection/stripping. Pure parsing, no network.
- **`internal/cache`** — atomic-pointer config snapshot. Reads are lock-free O(1); `Replace` swaps the whole snapshot atomically → new config is instant and in-flight requests keep their old snapshot.
- **`internal/proxy`** — the actual forwarding: `Attempt` → `attemptStream`/`attemptNonStream`, request rewriting (`request.go` — auth swap, hop-by-hop stripping, Gemini `?key=`/`alt=sse`), usage stripping.
- **`internal/sse`** — SSE framing + per-format frame classification (start/content/end/usage). Stateless classifiers; per-stream progress lives in a `ParseState`. Locates the usage blob but doesn't parse token fields (that's `usage`'s job).
- **`internal/stats`** — `Window` (time-bucketed ring-buffer sliding stats per `(channel, model)`, lazy epoch-based expiry, no background GC) + `Cooldown`.
- **`internal/router`** — routing decision (above).
- **`internal/aierr`** — single source of truth for the 3 error-envelope shapes (OpenAI/Claude/Gemini). `Write` for pre-commit failures, `WriteStream` for post-commit in-stream errors.
- **`internal/affinity`** — session-affinity ledger. `Store` interface is injectable (`WithAffinityStore`) so multi-instance backends (Redis) can replace the default in-memory impl without touching routing.
- **`internal/idgen`** — request-ID generation when the consumer doesn't supply one.

## Formats

Four inbound formats (`model.Format`), one handler each, all sharing `serve`:

| Format | Handler | Suggested mount path |
| --- | --- | --- |
| `openai_chat` | `OpenAIChatHandler` | `POST /v1/chat/completions` |
| `openai_responses` | `OpenAIResponsesHandler` | `POST /v1/responses` |
| `claude` | `ClaudeHandler` | `POST /v1/messages` |
| `gemini` | `GeminiHandler` | `POST /v1beta/models/{modelAndMethod}` |

Format only drives **protocol adaptation** (auth-header position, Gemini query params, response validation, usage extraction) — it is *not* a routing input. Session extraction is format-specific (`extract.go` / `Hooks.ExtractSession`): OpenAI reads a `session_id`/`session-id` header, Claude reads `metadata.user_id` from the body, Gemini has none.

## Testing conventions

- **Black-box harness** (`harness_test.go`, package `optaris_test`) drives the engine as a real consumer would: `New` + the four handlers + a middleware that injects `RouteContext` from `X-Test-*` headers + configurable `mockUpstream`. This verifies both behavior *and* that the public API is sufficient for a real embedder. Prefer extending this harness for engine-level tests.
- **Injectable clock** — `WithClock` lets tests drive T1/T2/T3, cooldowns, and the stats window with a fake clock. `math/rand/v2`'s `rand.IntN` and the cooldown predicate are likewise injected into `router` for deterministic tests.
- `internal/*` packages have focused unit tests alongside pure-function logic; the concurrency-heavy proxy/stats code warrants `-race`.
