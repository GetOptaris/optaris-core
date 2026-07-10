package optaris

import (
	"github.com/getoptaris/optaris-core/model"
	"github.com/getoptaris/optaris-core/settings"
)

// Config is the engine's **full config snapshot**: groups / channels / global settings. The engine
// itself persists nothing — the consumer reads config from its own store / files and loads it all
// in via New or LoadConfig; when config changes the consumer saves it, then loads the new Config
// in. The engine only ever holds one in-memory copy: atomic replace, instant effect, in-flight
// requests unaffected.
//
// Note: there is no API Key here. "Who may call, which group to route to, who to bill" is the
// consumer's auth / tenancy responsibility, injected per-request via RouteContext, not part of the
// config.
type Config struct {
	Groups   []model.Group
	Channels []model.Channel // channels carry their own BaseURL + upstream credential APIKey, required for forwarding
	Settings settings.Settings
}
