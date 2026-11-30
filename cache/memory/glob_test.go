package memory

import "testing"

func TestMatch(t *testing.T) {
	cases := []struct {
		pattern, s string
		want       bool
	}{
		{"*", "", true},
		{"app:*", "app:vol:a/b", true}, // a slash is just a byte
		{"app:*", "ap", false},
		{"a?c", "abc", true},
		{"a?c", "ac", false},
		{"a*c*e", "abxcdde", true},
		{"a*c*e", "abxcdd", false},
		{"[abc]x", "bx", true},
		{"[^abc]x", "bx", false},
		{"[a-c]x", "cx", true},
		{"[c-a]x", "bx", true},
		{"[a-c]x", "dx", false},
		{"\\*x", "*x", true},
		{"\\*x", "ax", false},
		{"[\\]]", "]", true},
	}
	for _, c := range cases {
		if got := match(c.pattern, c.s); got != c.want {
			t.Errorf("match(%q, %q) = %v, want %v", c.pattern, c.s, got, c.want)
		}
	}
}
