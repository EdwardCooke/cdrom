package auth

import "testing"

func TestPathMatchesAny(t *testing.T) {
	patterns := []string{"/api/agents/*/credentials/*/renew"}
	cases := []struct {
		path string
		want bool
	}{
		{"/api/agents/dev-agent/credentials/abc123/renew", true},
		{"/api/agents/dev-agent/credentials/abc123/rotate", false},
		{"/api/agents/dev-agent/credentials/renew", false},
		{"/api/agents/dev-agent/credentials/abc123/renew/extra", false},
		{"/api/other/credentials/abc123/renew", false},
		{"/api/agents//credentials/abc123/renew", false},
	}
	for _, tc := range cases {
		if got := pathMatchesAny(patterns, tc.path); got != tc.want {
			t.Errorf("pathMatchesAny(%q) = %v, want %v", tc.path, got, tc.want)
		}
	}
	if pathMatchesAny(nil, "/api/system/info") {
		t.Error("no patterns should match nothing")
	}
}
