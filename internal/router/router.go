// Package router holds the routing decision logic: filter candidate channels out of a
// group (Candidates), score them with a 4-metric ratio-normalized weighted score (Score),
// and randomly pick the best within an ε threshold (Select). All pure functions, with
// dependencies injected via parameters (config snapshot, dynamic metrics source, cooldown
// predicate, random source); no proxying, verifiable in isolation with constructed samples.
//
// The stats window and cooldown state for dynamic metrics live in internal/stats. Typical
// call chain (during entry-point assembly):
//
//	cands := router.Candidates(snap, groupID, model, clientType, cooldown.Cooled)
//	scored := router.Score(cands, model, window, settings.Weights, stream)
//	ch, err := router.Select(scored, settings.ScoreEpsilon, rand.IntN)
package router

import (
	"errors"

	"github.com/getoptaris/optaris-core/internal/cache"
	"github.com/getoptaris/optaris-core/model"
)

// ErrNoCandidates means there is no usable candidate channel (group missing / empty group /
// all candidates filtered out). Lets the entry point report "empty group / no candidates"
// back to the client.
var ErrNoCandidates = errors.New("router: no usable candidate channel")

// Candidates filters the candidate channels within a group out of the snapshot: those that
// support the requested model (exact string match), are not manually disabled, permit the request's
// client type (see allowsClient), and are not cooled down. **Does not filter by request format** —
// format is not a channel config field; which format a request should take is determined by the
// model + upstream capability, and a mismatch is treated as a user config problem (it fails on
// forwarding and triggers an upstream switch). Returned in the group's ChannelIDs order (stable, so
// upper layers and tests can assert on it). Returns nil when the group is missing or has no
// candidates.
//
// clientType is the classified client identity (see settings.Settings.ClassifyClient); "" means an
// unknown client, which is excluded from any channel that declares a non-empty allowlist.
//
// cooled is the predicate for "is this (channel, model) cooling down" (production passes
// stats.Cooldown.Cooled, tests pass a stub), inverting the dependency so router does not couple
// to the concrete type of the cooldown component.
func Candidates(snap *cache.Snapshot, groupID, modelName, clientType string, cooled func(channelID, model string) bool) []*model.Channel {
	g, ok := snap.Group(groupID)
	if !ok {
		return nil
	}
	out := make([]*model.Channel, 0, len(g.ChannelIDs))
	for _, chID := range g.ChannelIDs {
		ch, ok := snap.Channel(chID)
		if !ok || !ch.Enabled {
			continue
		}
		if !supportsModel(ch, modelName) {
			continue
		}
		if !allowsClient(ch, clientType) {
			continue
		}
		if cooled(chID, modelName) {
			continue
		}
		out = append(out, ch)
	}
	if len(out) == 0 {
		return nil
	}
	return out
}

// Select takes the highest score; candidates whose gap from the top is < eps count as tied, and
// pick randomly chooses one among them. pick(n) must return an index in [0,n) (production passes
// math/rand/v2's rand.IntN, tests pass a stub); when the tied set has only one, it returns
// directly without calling pick (deterministic). Empty candidates returns ErrNoCandidates.
func Select(scores []Scored, eps float64, pick func(n int) int) (*model.Channel, error) {
	if len(scores) == 0 {
		return nil, ErrNoCandidates
	}
	best := scores[0].Score
	for _, s := range scores[1:] {
		if s.Score > best {
			best = s.Score
		}
	}
	tied := make([]*model.Channel, 0, len(scores))
	for _, s := range scores {
		if best-s.Score < eps { // strictly less than eps; best's own gap is 0, always selected
			tied = append(tied, s.Channel)
		}
	}
	if len(tied) == 1 {
		return tied[0], nil
	}
	return tied[pick(len(tied))], nil
}

// supportsModel reports whether the channel supports the model (exact string match).
func supportsModel(ch *model.Channel, m string) bool {
	for _, x := range ch.Models {
		if x == m {
			return true
		}
	}
	return false
}

// allowsClient reports whether the channel permits this client type. An empty AllowedClients means
// no restriction (all clients allowed); otherwise the client type must be listed by name (an unknown
// client, clientType == "", never matches a non-empty allowlist).
func allowsClient(ch *model.Channel, clientType string) bool {
	if len(ch.AllowedClients) == 0 {
		return true
	}
	for _, c := range ch.AllowedClients {
		if c == clientType {
			return true
		}
	}
	return false
}
