package veil

import (
	"bytes"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func TestListBoxesReadsLiveAndSkipsJunk(t *testing.T) {
	root := initRoot(t)
	if err := os.MkdirAll(filepath.Join(root, "inbox", "builder-2", "new"), 0o755); err != nil {
		t.Fatal(err)
	}
	// A hand-created junk dir with an unsafe name must not crash ListBoxes.
	if err := os.MkdirAll(filepath.Join(root, "inbox", "..bad"), 0o755); err != nil {
		t.Fatal(err)
	}
	boxes, err := ListBoxes(root)
	if err != nil {
		t.Fatal(err)
	}
	found := map[string]bool{}
	for _, b := range boxes {
		found[b] = true
	}
	if !found["builder"] || !found["builder-2"] {
		t.Errorf("expected builder and builder-2 in %v", boxes)
	}
	if found["..bad"] {
		t.Errorf("unsafe box name leaked into ListBoxes: %v", boxes)
	}
}

func TestListBoxesEmptyTree(t *testing.T) {
	root := filepath.Join(t.TempDir(), ".veil") // never initialised
	boxes, err := ListBoxes(root)
	if err != nil {
		t.Fatal(err)
	}
	if len(boxes) != 0 {
		t.Errorf("expected no boxes for uninitialised tree, got %v", boxes)
	}
}

// TestScanNeverMutatesFiles is the read-only gate: scan must never rename or
// remove a message, even with content scanning enabled.
func TestScanNeverMutatesFiles(t *testing.T) {
	root := initRoot(t)
	mustSend(t, root, "builder", "normal")
	mustSend(t, root, "builder", "urgent")
	id := mustSend(t, root, "planner", "normal")
	items, _ := List(root, []string{"planner"}, []string{StateNew})
	if _, _, err := Read(root, items[0], false); err != nil { // put one in cur/
		t.Fatal(err)
	}

	before, err := List(root, []string{"builder", "planner"}, []string{StateNew, StateCur})
	if err != nil {
		t.Fatal(err)
	}
	beforePaths := map[string]string{} // id -> path
	for _, it := range before {
		beforePaths[it.ID] = it.Path
	}

	if _, err := Scan(root, []string{"builder", "planner"}, false, "", true, BuiltinRules(), false); err != nil {
		t.Fatal(err)
	}

	after, err := List(root, []string{"builder", "planner"}, []string{StateNew, StateCur})
	if err != nil {
		t.Fatal(err)
	}
	if len(after) != len(before) {
		t.Fatalf("file count changed: before %d, after %d", len(before), len(after))
	}
	for _, it := range after {
		wantPath, ok := beforePaths[it.ID]
		if !ok {
			t.Errorf("unexpected new id %s after scan", it.ID)
			continue
		}
		if it.Path != wantPath {
			t.Errorf("scan moved %s: %s -> %s", it.ID, wantPath, it.Path)
		}
	}
	if id == "" {
		t.Fatal("mustSend returned empty id")
	}
}

// TestScanRedactsSecrets is the redaction gate: a finding must never carry
// the raw secret, in the Finding struct or anywhere derived from it.
func TestScanRedactsSecrets(t *testing.T) {
	root := initRoot(t)
	const secret = "AKIAIOSFODNN7EXAMPLE"
	if _, err := Send(root, Meta{From: "planner", To: "external", Type: "fyi"}, "leaked key: "+secret); err != nil {
		t.Fatal(err)
	}
	snap, err := Scan(root, []string{"external"}, false, "", true, BuiltinRules(), false)
	if err != nil {
		t.Fatal(err)
	}
	if len(snap.Findings) == 0 {
		t.Fatal("expected a finding for the seeded secret")
	}
	for _, f := range snap.Findings {
		if strings.Contains(f.Redacted, secret) {
			t.Fatalf("Finding.Redacted leaked the raw secret: %+v", f)
		}
	}

	var human bytes.Buffer
	RenderFindings(&human, snap.Findings)
	if strings.Contains(human.String(), secret) {
		t.Errorf("human render leaked the raw secret:\n%s", human.String())
	}

	data, err := json.Marshal(snap)
	if err != nil {
		t.Fatal(err)
	}
	if strings.Contains(string(data), secret) {
		t.Errorf("JSON output leaked the raw secret:\n%s", data)
	}
}

func TestScanOversightCounts(t *testing.T) {
	root := initRoot(t)
	mustSend(t, root, "builder", "normal")
	mustSend(t, root, "builder", "urgent")
	id3 := mustSend(t, root, "builder", "normal")
	items, _ := List(root, []string{"builder"}, []string{StateNew})
	for _, it := range items {
		if it.ID == id3 {
			if _, _, err := Read(root, it, false); err != nil {
				t.Fatal(err)
			}
		}
	}
	if err := SaveRow(root, Row{Agent: "builder", Role: "builder", Status: "active"}); err != nil {
		t.Fatal(err)
	}

	snap, err := Scan(root, []string{"builder", "planner"}, false, "", false, nil, false)
	if err != nil {
		t.Fatal(err)
	}

	var builder, planner *BoxSummary
	for i := range snap.Boxes {
		switch snap.Boxes[i].Box {
		case "builder":
			builder = &snap.Boxes[i]
		case "planner":
			planner = &snap.Boxes[i]
		}
	}
	if builder == nil || planner == nil {
		t.Fatalf("expected both boxes in summary: %+v", snap.Boxes)
	}
	if builder.Unread != 2 || builder.InProgress != 1 {
		t.Errorf("builder counts wrong: %+v", builder)
	}
	if !builder.Live {
		t.Errorf("builder should be live (has an active board row): %+v", builder)
	}
	if planner.Unread != 0 || planner.InProgress != 0 || planner.Live {
		t.Errorf("planner should be empty and not live: %+v", planner)
	}
	if len(snap.Urgent) != 1 {
		t.Fatalf("expected 1 urgent item, got %d", len(snap.Urgent))
	}
}

func TestScanOldestUnreadPicksSmallestID(t *testing.T) {
	root := initRoot(t)
	first := mustSend(t, root, "builder", "normal")
	time.Sleep(2 * time.Second) // filenames carry second resolution; force ordering
	mustSend(t, root, "builder", "normal")

	snap, err := Scan(root, []string{"builder"}, false, "", false, nil, false)
	if err != nil {
		t.Fatal(err)
	}
	if len(snap.Boxes) != 1 || snap.Boxes[0].OldestUnread != first {
		t.Errorf("expected oldest unread %s, got %+v", first, snap.Boxes)
	}
}

func TestRenderOversightUrgentOnlySuppressesByBox(t *testing.T) {
	root := initRoot(t)
	mustSend(t, root, "builder", "urgent")
	snap, err := Scan(root, []string{"builder"}, false, "", false, nil, false)
	if err != nil {
		t.Fatal(err)
	}

	var full bytes.Buffer
	RenderOversight(&full, snap, false)
	if !strings.Contains(full.String(), "BY BOX") {
		t.Error("expected BY BOX section when urgentOnly is false")
	}

	var urgentOnly bytes.Buffer
	RenderOversight(&urgentOnly, snap, true)
	if strings.Contains(urgentOnly.String(), "BY BOX") {
		t.Error("BY BOX section should be suppressed with urgentOnly")
	}
	if !strings.Contains(urgentOnly.String(), "URGENT") {
		t.Error("URGENT section should still render with urgentOnly")
	}
}

func TestRenderOversightByBoxSortsUrgentFirst(t *testing.T) {
	root := initRoot(t)
	// planner's mail is older (waited longer) but normal priority; builder's
	// is newer but urgent. Per the design (has-urgent desc, oldest-unread asc), the
	// urgent box must still float above the older non-urgent one.
	mustSend(t, root, "planner", "normal")
	time.Sleep(1100 * time.Millisecond)
	mustSend(t, root, "builder", "urgent")

	snap, err := Scan(root, []string{"planner", "builder"}, false, "", false, nil, false)
	if err != nil {
		t.Fatal(err)
	}

	var out bytes.Buffer
	RenderOversight(&out, snap, false)
	body := out.String()
	byBox := body[strings.Index(body, "BY BOX"):]
	if i, j := strings.Index(byBox, "builder"), strings.Index(byBox, "planner"); i == -1 || j == -1 || i > j {
		t.Errorf("expected urgent builder row before older non-urgent planner row:\n%s", byBox)
	}
}

func TestScanBoxGlobNoMatchIsZeroNotError(t *testing.T) {
	root := initRoot(t)
	mustSend(t, root, "builder", "normal")
	snap, err := Scan(root, nil, false, "", false, nil, false)
	if err != nil {
		t.Fatal(err)
	}
	if len(snap.Boxes) != 0 || len(snap.Urgent) != 0 {
		t.Errorf("expected zeros for an empty box list, got %+v", snap)
	}
}

func TestScanIncludeArchiveFindingsDoNotInflateCounts(t *testing.T) {
	root := initRoot(t)
	const secret = "AKIAIOSFODNN7EXAMPLE"
	id, err := Send(root, Meta{From: "planner", To: "builder", Type: "fyi"}, "secret: "+secret)
	if err != nil {
		t.Fatal(err)
	}
	it, err := Find(root, []string{"builder"}, id)
	if err != nil {
		t.Fatal(err)
	}
	if _, _, err := Read(root, it, false); err != nil {
		t.Fatal(err)
	}
	it, err = Find(root, []string{"builder"}, id)
	if err != nil {
		t.Fatal(err)
	}
	if err := Done(root, it); err != nil {
		t.Fatal(err)
	}

	snap, err := Scan(root, []string{"builder"}, true, "", true, BuiltinRules(), false)
	if err != nil {
		t.Fatal(err)
	}
	if snap.Boxes[0].Unread != 0 || snap.Boxes[0].InProgress != 0 {
		t.Errorf("archived message inflated oversight counts: %+v", snap.Boxes[0])
	}
	if len(snap.Findings) == 0 {
		t.Error("expected the archived secret to still be found with --include-archive")
	}
}

func TestScanIncludeArchiveSinceBoundsMonths(t *testing.T) {
	root := initRoot(t)
	old := filepath.Join(root, "archive", "2020-01")
	recent := filepath.Join(root, "archive", "2030-01")
	if err := os.MkdirAll(old, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(recent, 0o755); err != nil {
		t.Fatal(err)
	}
	write := func(dir string) {
		content := BuildMessage(Meta{From: "planner", To: "builder", Type: "fyi"}, "hello")
		if err := os.WriteFile(filepath.Join(dir, Filename("planner", "fyi", "x", time.Now())), []byte(content), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	write(old)
	write(recent)

	snap, err := Scan(root, []string{"builder"}, true, "2025-01", false, nil, false)
	if err != nil {
		t.Fatal(err)
	}
	if len(snap.Items) != 1 {
		t.Fatalf("expected only the 2030-01 archive item with --since 2025-01, got %d items", len(snap.Items))
	}
}

func TestDiff(t *testing.T) {
	prev := Snapshot{
		Items:  []Item{{ID: "a"}, {ID: "b"}},
		Urgent: []Item{{ID: "a"}},
		Findings: []Finding{
			{MsgID: "a", Rule: "secret/aws-access-key", Location: "body:L1"},
		},
	}
	curr := Snapshot{
		Items:  []Item{{ID: "a"}, {ID: "c"}},
		Urgent: []Item{{ID: "a"}, {ID: "c"}},
		Findings: []Finding{
			{MsgID: "a", Rule: "secret/aws-access-key", Location: "body:L1"},
			{MsgID: "c", Rule: "injection/ignore-previous", Location: "body:L2"},
		},
	}
	delta := Diff(prev, curr)
	if len(delta.NewUrgent) != 1 || delta.NewUrgent[0].ID != "c" {
		t.Errorf("expected new urgent [c], got %+v", delta.NewUrgent)
	}
	if len(delta.Resolved) != 1 || delta.Resolved[0] != "b" {
		t.Errorf("expected resolved [b], got %v", delta.Resolved)
	}
	if len(delta.NewFindings) != 1 || delta.NewFindings[0].MsgID != "c" {
		t.Errorf("expected 1 new finding for c, got %+v", delta.NewFindings)
	}
}

// TestScanToleratesConcurrentMutation is the concurrency gate: a file
// vanishing mid-scan must not error or crash the pass.
func TestScanToleratesConcurrentMutation(t *testing.T) {
	root := initRoot(t)
	for i := 0; i < 20; i++ {
		mustSend(t, root, "builder", "normal")
	}
	items, _ := List(root, []string{"builder"}, []string{StateNew})
	target := items[0].Path

	done := make(chan struct{})
	go func() {
		defer close(done)
		os.Remove(target)
	}()

	for i := 0; i < 50; i++ {
		if _, err := Scan(root, []string{"builder"}, false, "", true, BuiltinRules(), false); err != nil {
			t.Fatalf("scan errored on concurrent mutation: %v", err)
		}
	}
	<-done
}
