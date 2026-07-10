package settings

import (
	"encoding/json"
	"time"
)

// Duration 是 time.Duration 的 JSON 包装：对外用人类可读的时长字符串
// （"20s" / "10m" / "1m30s"），而非裸数字（避免「秒还是毫秒」的歧义）或
// time.Duration 默认的纳秒整数。settings 里所有超时 / 时长字段都用它。
//
//   - 序列化：回吐 Go 标准 time.Duration.String()（如 60s → "1m0s"、10m → "10m0s"）。
//   - 反序列化：用 time.ParseDuration，故输入可写成 "60s" / "1m0s" / "10m" 等任意形式。
type Duration time.Duration

// MarshalJSON 把时长写成带引号的字符串（Go 标准 String() 形式）。
func (d Duration) MarshalJSON() ([]byte, error) {
	return json.Marshal(time.Duration(d).String())
}

// UnmarshalJSON 接受字符串形式的时长，用 time.ParseDuration 解析。
// 非字符串或不可解析的输入返回错误（在 PATCH 路径上会被管理接口映射成 invalid_request）。
func (d *Duration) UnmarshalJSON(b []byte) error {
	var s string
	if err := json.Unmarshal(b, &s); err != nil {
		return err
	}
	parsed, err := time.ParseDuration(s)
	if err != nil {
		return err
	}
	*d = Duration(parsed)
	return nil
}
