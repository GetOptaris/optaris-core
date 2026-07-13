package optaris

import "testing"

func TestParseClaudeSession(t *testing.T) {
	cases := []struct {
		name string
		body string
		want string
	}{
		{
			name: "claude code nested json unwraps inner session_id",
			body: `{"metadata":{"user_id":"{\"device_id\":\"b9f5\",\"account_uuid\":\"\",\"session_id\":\"ebf6a0f7-9e5d-4f10-938f-fa5b485dadfa\"}"}}`,
			want: "ebf6a0f7-9e5d-4f10-938f-fa5b485dadfa",
		},
		{
			name: "plain opaque user_id falls back to the raw value",
			body: `{"metadata":{"user_id":"legacy-hash-abc123"}}`,
			want: "legacy-hash-abc123",
		},
		{
			name: "json user_id without session_id falls back to the raw value",
			body: `{"metadata":{"user_id":"{\"device_id\":\"b9f5\",\"account_uuid\":\"\"}"}}`,
			want: `{"device_id":"b9f5","account_uuid":""}`,
		},
		{
			name: "json user_id without session_id (only account_uuid) falls back to the raw value",
			body: `{"metadata":{"user_id":"{\"account_uuid\":\"\"}"}}`,
			want: `{"account_uuid":""}`,
		},
		{
			name: "empty user_id returns empty",
			body: `{"metadata":{"user_id":""}}`,
			want: "",
		},
		{
			name: "missing metadata returns empty",
			body: `{"model":"claude-3"}`,
			want: "",
		},
		{
			name: "malformed body returns empty",
			body: `not json at all`,
			want: "",
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := parseClaudeSession([]byte(tc.body)); got != tc.want {
				t.Errorf("parseClaudeSession() = %q, want %q", got, tc.want)
			}
		})
	}
}
