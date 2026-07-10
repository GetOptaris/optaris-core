package settings

import "testing"

func TestResolveN(t *testing.T) {
	s := Default() // ClientRules: claude→0, codex→0; DefaultRetryN=3
	cases := map[string]int{
		"claude-cli/1.2.3":    0,
		"codex/0.1":           0,
		"Mozilla/5.0":         3,
		"":                    3,
		"my-claude-wrapper/9": 0, // substring containment counts as a match
	}
	for ua, want := range cases {
		if got := s.ResolveN(ua); got != want {
			t.Errorf("ResolveN(%q) = %d, want %d", ua, got, want)
		}
	}
}

func TestResolveNAllStringsMustMatch(t *testing.T) {
	s := Settings{
		DefaultRetryN: 5,
		ClientRules:   []ClientRule{{Strings: []string{"foo", "bar"}, N: 1}},
	}
	if got := s.ResolveN("has-foo-only"); got != 5 {
		t.Errorf("a partial match should not count as a match: got %d, want 5", got)
	}
	if got := s.ResolveN("has-foo-and-bar"); got != 1 {
		t.Errorf("all substrings matching should count as a match: got %d, want 1", got)
	}
}
