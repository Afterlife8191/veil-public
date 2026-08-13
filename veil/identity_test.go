package veil

import (
	"reflect"
	"testing"
)

func TestResolveIdentityPrecedence(t *testing.T) {
	t.Setenv("VEIL_ROLE", "analyst")
	t.Setenv("VEIL_AGENT", "analyst-9")

	// Flags win over env.
	if got := ResolveIdentity("builder", "builder-2"); got != (Identity{"builder", "builder-2"}) {
		t.Errorf("flags should win: %+v", got)
	}
	// Env used when flags empty.
	if got := ResolveIdentity("", ""); got != (Identity{"analyst", "analyst-9"}) {
		t.Errorf("env fallback: %+v", got)
	}
}

func TestResolveIdentityAgentDefaultsToRole(t *testing.T) {
	t.Setenv("VEIL_ROLE", "")
	t.Setenv("VEIL_AGENT", "")
	got := ResolveIdentity("Builder", "")
	if got != (Identity{"builder", "builder"}) {
		t.Errorf("agent should default to role (lowercased): %+v", got)
	}
}

func TestBoxes(t *testing.T) {
	cases := []struct {
		id   Identity
		want []string
	}{
		{Identity{"builder", "builder"}, []string{"builder"}},
		{Identity{"builder", "builder-2"}, []string{"builder", "builder-2"}},
		{Identity{"", ""}, nil},
	}
	for _, c := range cases {
		if got := c.id.Boxes(); !reflect.DeepEqual(got, c.want) {
			t.Errorf("Boxes(%+v) = %v, want %v", c.id, got, c.want)
		}
	}
}
