package veil

import "testing"

func TestValidateName(t *testing.T) {
	valid := []string{"builder", "builder-2", "planner", "a", "archivist", "x9"}
	for _, v := range valid {
		if err := ValidateName("id", v); err != nil {
			t.Errorf("ValidateName(%q) should pass, got %v", v, err)
		}
	}
	invalid := []string{
		"", "..", ".", "../../x", "a/b", `a\b`, "-leading", "UPPER",
		"has space", "dot.name", "/abs", "trailing/",
	}
	for _, v := range invalid {
		if err := ValidateName("id", v); err == nil {
			t.Errorf("ValidateName(%q) should fail", v)
		}
	}
}
