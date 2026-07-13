package settings

import "testing"

func TestResolveN(t *testing.T) {
	s := Default() // ClientRules: claude_desktop→0, claude→0, codex→0; DefaultRetryN=3
	cases := map[string]int{
		"claude-cli/1.2.3":    0,
		"claude-desktop-3p":   0,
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

func TestClassifyClient(t *testing.T) {
	s := Default() // ClientRules: claude_desktop, claude→claude_code, codex→codex
	cases := map[string]string{
		"claude-cli/1.2.3":    "claude_code",
		"claude-desktop-3p":   "claude_desktop", // more specific rule precedes claude_code (both contain "claude")
		"codex/0.1":           "codex",
		"my-claude-wrapper/9": "claude_code", // substring containment counts as a match
		"Mozilla/5.0":         "",            // no rule matches → unknown client
		"":                    "",
	}
	for ua, want := range cases {
		if got := s.ClassifyClient(ua); got != want {
			t.Errorf("ClassifyClient(%q) = %q, want %q", ua, got, want)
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
