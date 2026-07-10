package optaris

import (
	"github.com/getoptaris/optaris-core/model"
	"github.com/getoptaris/optaris-core/settings"
)

// Config 是引擎的**全量配置快照**：分组 / 渠道 / 全局设置。引擎自身不持久化——使用方
// 从自己的库 / 文件读出配置，经 New 或 LoadConfig 整份灌入；改配置时使用方自己存好、
// 再把新的 Config 灌进来。引擎永远只持有内存里的一份，原子替换、立即生效、不影响在途请求。
//
// 注意：这里没有 API Key。「谁能调用、路由到哪个分组、记账给谁」是使用方的鉴权 / 租户
// 职责，经每次请求的 RouteContext 注入，不进配置。
type Config struct {
	Groups   []model.Group
	Channels []model.Channel // 渠道自带 BaseURL + 上游凭证 APIKey，转发必需
	Settings settings.Settings
}
