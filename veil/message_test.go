package veil

import (
	"sort"
	"testing"
	"time"
)

func TestBuildParseRoundTrip(t *testing.T) {
	m := Meta{
		From: "planner-1", To: "builder", Type: "handoff",
		Re: "feat/x", Priority: "urgent", Thread: "x",
		Created: "2026-07-08T14:30:00",
	}
	body := "## Context\nBuild the thing.\n"
	got, gotBody := ParseMessage(BuildMessage(m, body))
	if got != m {
		t.Errorf("meta round-trip mismatch:\n got %+v\nwant %+v", got, m)
	}
	if gotBody != body {
		t.Errorf("body round-trip mismatch: got %q want %q", gotBody, body)
	}
}

func TestParseNoFrontmatter(t *testing.T) {
	m, body := ParseMessage("just a body\nno fence\n")
	if (m != Meta{}) {
		t.Errorf("expected empty meta, got %+v", m)
	}
	if body != "just a body\nno fence\n" {
		t.Errorf("body mismatch: %q", body)
	}
}

func TestParseFenceMustBeFullLine(t *testing.T) {
	// A body line beginning with "---" but not equal to it must NOT terminate
	// the frontmatter early.
	text := "---\nfrom: a\n---not-a-fence\nto: b\n---\n\nreal body\n"
	m, body := ParseMessage(text)
	if m.From != "a" || m.To != "b" {
		t.Errorf("fence parsed early: meta=%+v", m)
	}
	if body != "real body\n" {
		t.Errorf("body mismatch: %q", body)
	}
}

func TestParseNoClosingFence(t *testing.T) {
	// Missing closing fence -> treat entire input as body, empty meta.
	text := "---\nfrom: a\nto: b\n"
	m, body := ParseMessage(text)
	if (m != Meta{}) || body != text {
		t.Errorf("unterminated frontmatter should be all-body: meta=%+v body=%q", m, body)
	}
}

func TestParseCRLF(t *testing.T) {
	text := "---\r\nfrom: a\r\nto: b\r\n---\r\n\r\nbody line\r\n"
	m, body := ParseMessage(text)
	if m.From != "a" || m.To != "b" {
		t.Errorf("CRLF frontmatter not parsed: %+v", m)
	}
	if body != "body line\r\n" {
		t.Errorf("CRLF body mismatch: %q", body)
	}
}

func TestSlugify(t *testing.T) {
	cases := map[string]string{
		"feat/Feature-A":       "feat-feature-a",
		"  Hello World!!  ":    "hello-world",
		"":                     "msg",
		"@@@":                  "msg",
		"internal/a/func_B.go": "internal-a-func-b-go",
	}
	for in, want := range cases {
		if got := Slugify(in, 40); got != want {
			t.Errorf("Slugify(%q) = %q, want %q", in, got, want)
		}
	}
}

func TestFilenameSortsChronologically(t *testing.T) {
	base := time.Date(2026, 7, 8, 14, 0, 0, 0, time.UTC)
	var names []string
	for i := 0; i < 5; i++ {
		names = append(names, Filename("a", "fyi", "s", base.Add(time.Duration(i)*time.Second)))
	}
	sorted := append([]string(nil), names...)
	sort.Strings(sorted)
	for i := range names {
		if names[i] != sorted[i] {
			t.Fatalf("filenames not chronological by sort:\n got %v\nwant %v", sorted, names)
		}
	}
}

func TestIDFromName(t *testing.T) {
	if got := IDFromName("20260708-140000-ab12_a_fyi_s.md"); got != "20260708-140000-ab12_a_fyi_s" {
		t.Errorf("IDFromName = %q", got)
	}
}
