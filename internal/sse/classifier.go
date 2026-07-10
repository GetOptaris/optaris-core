package sse

import (
	"encoding/json"
	"strings"

	"github.com/getoptaris/optaris-core/model"
)

// RawUsage is the unparsed raw JSON of the event that carries usage. This package only **points
// out** that "this event carries usage" and hands out the **entire event data** verbatim, without
// parsing fields or understanding each format's semantics; all token-field mapping (prompt_tokens /
// usageMetadata / cache_creation ...) belongs entirely to the usage extraction layer. This keeps
// the package pure framing + classification, decoupled from concrete token fields, so it need not
// change when usage mapping changes.
type RawUsage = json.RawMessage

// Classification is the unified verdict for a single frame.
type Classification struct {
	Ignore         bool     // should be ignored (e.g. Claude ping); excluded from start-event verdict and forwarding timing
	IsStart        bool     // protocol start event (commit point); true only for the first one per stream
	IsContent      bool     // this event truly carries content (true for every content-bearing event) — the proxy refreshes the "last-content moment" from it
	IsFirstContent bool     // first content-bearing event (first-token timing point); the first among IsContent
	IsEnd          bool     // protocol end event
	Usage          RawUsage // if this event carries usage, gives the raw JSON of the entire event data, otherwise nil
}

// ParseState records a single stream's progress so IsStart / IsFirstContent are true only the first
// time. One per stream.
type ParseState struct {
	started      bool // start event already seen
	firstContent bool // first content-bearing event already seen
}

// NewParseState returns a brand-new parse state (equivalent to &ParseState{}, letting callers
// express intent clearly).
func NewParseState() *ParseState { return &ParseState{} }

// Classifier classifies each frame per a given format. Implementations are stateless; all progress
// lives on the passed-in *ParseState.
type Classifier interface {
	Classify(frame Frame, state *ParseState) Classification
}

// ClassifierFor returns the matching classifier per model.Format; an unknown format returns nil
// (callers only ever pass one of the four known formats).
func ClassifierFor(format model.Format) Classifier {
	switch format {
	case model.FormatClaude:
		return claudeClassifier{}
	case model.FormatOpenAIChat:
		return openAIChatClassifier{}
	case model.FormatOpenAIResponses:
		return openAIResponsesClassifier{}
	case model.FormatGemini:
		return geminiClassifier{}
	default:
		return nil
	}
}

// markStart sets IsStart once this frame is confirmed to be the start event — state.started
// guarantees it is true only the first time.
func markStart(c *Classification, state *ParseState) {
	if !state.started {
		c.IsStart = true
		state.started = true
	}
}

// markContent sets IsContent once this frame is confirmed to carry content, and sets IsFirstContent
// per state (first time only). The two marks are independent: some formats' (OpenAI Chat / Gemini)
// start frame may carry content at the same time, so IsStart and IsFirstContent land on the same
// frame.
func markContent(c *Classification, state *ParseState) {
	c.IsContent = true
	if !state.firstContent {
		c.IsFirstContent = true
		state.firstContent = true
	}
}

// rawUsage turns the entire event data into RawUsage. Frame.Data is a string (immutable), so the
// handed-out slice is lifetime-safe.
func rawUsage(data string) RawUsage {
	return RawUsage(data)
}

// jsonPresent reports whether a piece of raw JSON is "present and non-null".
func jsonPresent(raw json.RawMessage) bool {
	s := strings.TrimSpace(string(raw))
	return s != "" && s != "null"
}

// nonEmpty reports whether a string pointer is non-nil and non-empty.
func nonEmpty(s *string) bool {
	return s != nil && *s != ""
}
