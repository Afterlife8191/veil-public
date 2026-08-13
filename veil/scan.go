package veil

import (
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"time"
)

// BoxSummary is one box's live-mail roll-up for the oversight view.
type BoxSummary struct {
	Box          string `json:"box"`
	Unread       int    `json:"unread"`
	InProgress   int    `json:"in_progress"`
	OldestUnread string `json:"oldest_unread,omitempty"`
	Live         bool   `json:"live"`
}

// Snapshot is one read-only pass over the tree: everything scan renders.
//
// A Snapshot is best-effort / eventually-consistent: a file may move
// new->cur->archive mid-pass under a concurrent session, and Scan tolerates
// that. Nothing may build enforcement on a Snapshot; it exists for oversight
// only.
type Snapshot struct {
	Boxes    []BoxSummary `json:"boxes"`
	Urgent   []Item       `json:"urgent"`
	Items    []Item       `json:"-"`
	Findings []Finding    `json:"findings"`
	TakenAt  time.Time    `json:"taken_at"`
}

// ListBoxes returns every existing inbox box name under root, sorted.
// Instance boxes (e.g. "builder-2") are created lazily, so this reads
// inbox/ live rather than trusting the default Roles list. Names failing
// ValidateName are skipped defensively (a hand-created junk dir cannot
// crash scan). Missing inbox/ returns an empty slice, not an error.
func ListBoxes(root string) ([]string, error) {
	entries, err := os.ReadDir(filepath.Join(root, "inbox"))
	if err != nil {
		if os.IsNotExist(err) {
			return nil, nil
		}
		return nil, err
	}
	var boxes []string
	for _, e := range entries {
		if !e.IsDir() {
			continue
		}
		if ValidateName("box", e.Name()) != nil {
			continue
		}
		boxes = append(boxes, e.Name())
	}
	sort.Strings(boxes)
	return boxes, nil
}

// Scan builds one read-only snapshot over new/ and cur/ for boxes, plus
// archive/<YYYY-MM>/ (months >= since, when since is non-empty) if
// includeArchive is set. content=false skips the Layer B detectors; entropy
// enables the high-entropy heuristic within Detect. Scan never renames or
// otherwise mutates a message file.
func Scan(root string, boxes []string, includeArchive bool, since string, content bool, rules []Rule, entropy bool) (Snapshot, error) {
	items, err := List(root, boxes, []string{StateNew, StateCur})
	if err != nil {
		return Snapshot{}, err
	}
	if includeArchive {
		archived, err := listArchive(root, boxes, since)
		if err != nil {
			return Snapshot{}, err
		}
		items = append(items, archived...)
	}

	live, err := liveBoxes(root)
	if err != nil {
		return Snapshot{}, err
	}

	summaries := make([]BoxSummary, 0, len(boxes))
	for _, box := range boxes {
		bs := BoxSummary{Box: box, Live: live[box]}
		for _, it := range items {
			if it.Box != box || it.State == "archive" {
				continue
			}
			switch it.State {
			case StateNew:
				bs.Unread++
				if bs.OldestUnread == "" || it.ID < bs.OldestUnread {
					bs.OldestUnread = it.ID
				}
			case StateCur:
				bs.InProgress++
			}
		}
		summaries = append(summaries, bs)
	}

	var urgent []Item
	for _, it := range items {
		if it.State != "archive" && it.Meta.Priority == "urgent" {
			urgent = append(urgent, it)
		}
	}

	var findings []Finding
	if content {
		for _, it := range items {
			data, err := os.ReadFile(it.Path)
			if err != nil {
				if os.IsNotExist(err) {
					continue // concurrently moved; same tolerance as List
				}
				return Snapshot{}, err
			}
			meta, body := ParseMessage(string(data))
			findings = append(findings, Detect(it, meta, body, rules, entropy)...)
		}
		sortFindings(findings)
	}

	return Snapshot{
		Boxes:    summaries,
		Urgent:   urgent,
		Items:    items,
		Findings: findings,
		TakenAt:  time.Now(),
	}, nil
}

// liveBoxes reports, per box name, whether some board row with a non-"done"
// status names it as Agent or Role.
func liveBoxes(root string) (map[string]bool, error) {
	rows, err := LoadRows(root)
	if err != nil {
		return nil, err
	}
	live := make(map[string]bool, len(rows))
	for _, r := range rows {
		if r.Status == "done" {
			continue
		}
		if r.Agent != "" {
			live[r.Agent] = true
		}
		if r.Role != "" {
			live[r.Role] = true
		}
	}
	return live, nil
}

// listArchive walks archive/<YYYY-MM>/ for months >= since (when since is
// non-empty; string compare on "YYYY-MM", same semantics as export), and
// returns items addressed to any of boxes (matched against Meta.To), with
// State "archive".
func listArchive(root string, boxes []string, since string) ([]Item, error) {
	wanted := make(map[string]bool, len(boxes))
	for _, b := range boxes {
		wanted[b] = true
	}
	archiveDir := filepath.Join(root, "archive")
	months, err := os.ReadDir(archiveDir)
	if err != nil {
		if os.IsNotExist(err) {
			return nil, nil
		}
		return nil, err
	}
	var items []Item
	for _, mo := range months {
		if !mo.IsDir() {
			continue
		}
		month := mo.Name()
		if since != "" && month < since {
			continue
		}
		monthDir := filepath.Join(archiveDir, month)
		entries, err := os.ReadDir(monthDir)
		if err != nil {
			if os.IsNotExist(err) {
				continue
			}
			return nil, err
		}
		for _, e := range entries {
			if e.IsDir() || !strings.HasSuffix(e.Name(), ".md") {
				continue
			}
			path := filepath.Join(monthDir, e.Name())
			data, err := os.ReadFile(path)
			if err != nil {
				if os.IsNotExist(err) {
					continue
				}
				return nil, err
			}
			meta, _ := ParseMessage(string(data))
			if !wanted[meta.To] {
				continue
			}
			items = append(items, Item{
				ID: IDFromName(e.Name()), Box: meta.To, State: "archive",
				Path: path, Meta: meta,
			})
		}
	}
	return items, nil
}

// idTimestamp parses the chronological stamp out of a message id
// ("<YYYYMMDD-HHMMSS>-<rand>_..."), returning ok=false if it doesn't match
// the expected shape (e.g. a hand-crafted id).
func idTimestamp(id string) (time.Time, bool) {
	head, _, _ := strings.Cut(id, "_")
	parts := strings.SplitN(head, "-", 3)
	if len(parts) < 2 {
		return time.Time{}, false
	}
	t, err := time.ParseInLocation("20060102-150405", parts[0]+"-"+parts[1], time.Local)
	if err != nil {
		return time.Time{}, false
	}
	return t, true
}

// humanAge formats the duration since t compactly: "3h12m", "40m", "9s".
func humanAge(t time.Time) string {
	d := time.Since(t)
	if d < 0 {
		d = 0
	}
	h := int(d / time.Hour)
	m := int(d/time.Minute) % 60
	s := int(d/time.Second) % 60
	switch {
	case h > 0:
		return fmt.Sprintf("%dh%dm", h, m)
	case m > 0:
		return fmt.Sprintf("%dm", m)
	default:
		return fmt.Sprintf("%ds", s)
	}
}

// itemAge resolves the age of an item for display: the id's chronological
// stamp, falling back to Meta.Created, falling back to "?" if neither parses.
func itemAge(it Item) string {
	if t, ok := idTimestamp(it.ID); ok {
		return humanAge(t)
	}
	if it.Meta.Created != "" {
		if t, err := time.ParseInLocation("2006-01-02T15:04:05", it.Meta.Created, time.Local); err == nil {
			return humanAge(t)
		}
	}
	return "?"
}

// RenderOversight writes the SUMMARY / URGENT / BY BOX sections (Layer A) to
// w. urgentOnly suppresses the BY BOX table.
func RenderOversight(w io.Writer, snap Snapshot, urgentOnly bool) {
	unread, wip := 0, 0
	for _, bs := range snap.Boxes {
		unread += bs.Unread
		wip += bs.InProgress
	}
	oldestBox := oldestUnreadBox(snap.Boxes)
	if unread == 0 {
		fmt.Fprintf(w, "SUMMARY  0 unread across %d boxes\n", len(snap.Boxes))
	} else {
		age := "?"
		if oldestBox != nil {
			if t, ok := idTimestamp(oldestBox.OldestUnread); ok {
				age = humanAge(t)
			}
		}
		fmt.Fprintf(w, "SUMMARY  %d boxes · %d unread · %d in-progress · %d urgent · oldest unread %s\n",
			len(snap.Boxes), unread, wip, len(snap.Urgent), age)
	}

	if len(snap.Urgent) > 0 {
		fmt.Fprintf(w, "\nURGENT (%d)\n", len(snap.Urgent))
		for _, it := range snap.Urgent {
			re := it.Meta.Re
			if re == "" {
				re = "-"
			}
			fmt.Fprintf(w, "  ! %-13s %-9s re: %-24s %s\n", it.Box, orDash(it.Meta.Type), re, itemAge(it))
		}
	}

	if urgentOnly {
		return
	}

	fmt.Fprintf(w, "\nBY BOX          unread  wip  oldest   live\n")
	rows := append([]BoxSummary(nil), snap.Boxes...)
	sortByBoxRows(rows, urgentBoxSet(snap.Urgent))
	for _, bs := range rows {
		oldest := "-"
		if bs.OldestUnread != "" {
			if t, ok := idTimestamp(bs.OldestUnread); ok {
				oldest = humanAge(t)
			}
		}
		liveCol := "-"
		if bs.Live {
			liveCol = "yes"
		}
		hint := ""
		if bs.Unread > 0 && !bs.Live {
			hint = "        <- mail waiting, no live session"
		}
		fmt.Fprintf(w, "  %-14s %6d %4d   %-7s %-4s%s\n",
			bs.Box, bs.Unread, bs.InProgress, oldest, liveCol, hint)
	}
}

func oldestUnreadBox(boxes []BoxSummary) *BoxSummary {
	var best *BoxSummary
	for i := range boxes {
		if boxes[i].OldestUnread == "" {
			continue
		}
		if best == nil || boxes[i].OldestUnread < best.OldestUnread {
			best = &boxes[i]
		}
	}
	return best
}

// urgentBoxSet returns the set of box names carrying at least one urgent item.
func urgentBoxSet(urgent []Item) map[string]bool {
	set := make(map[string]bool, len(urgent))
	for _, it := range urgent {
		set[it.Box] = true
	}
	return set
}

// sortByBoxRows orders rows per the design: has-urgent desc, then oldest-unread asc.
// Boxes with no unread mail (empty OldestUnread) sort last within their
// urgency tier.
func sortByBoxRows(rows []BoxSummary, urgent map[string]bool) {
	sort.SliceStable(rows, func(i, j int) bool {
		ui, uj := urgent[rows[i].Box], urgent[rows[j].Box]
		if ui != uj {
			return ui // urgent boxes first
		}
		oi, oj := rows[i].OldestUnread, rows[j].OldestUnread
		if oi == "" && oj == "" {
			return false
		}
		if oi == "" {
			return false
		}
		if oj == "" {
			return true
		}
		return oi < oj
	})
}

func orDash(s string) string {
	if s == "" {
		return "-"
	}
	return s
}

// RenderFindings writes the FINDINGS section (Layer B) to w.
func RenderFindings(w io.Writer, findings []Finding) {
	fmt.Fprintf(w, "\nFINDINGS (%d)\n", len(findings))
	for _, f := range findings {
		fmt.Fprintf(w, "  [%s/%s] %-13s %-28s %-16s %s\n",
			f.Category, f.Severity, f.Box, f.Rule, f.Location, f.Redacted)
	}
}

// WatchDelta describes what changed between two snapshots.
type WatchDelta struct {
	NewUrgent   []Item
	Resolved    []string
	NewFindings []Finding
}

// Diff computes prev -> curr. Identity of an item is its id; identity of a
// finding is (MsgID, Rule, Location). Pure function.
func Diff(prev, curr Snapshot) WatchDelta {
	prevUrgent := make(map[string]bool, len(prev.Urgent))
	for _, it := range prev.Urgent {
		prevUrgent[it.ID] = true
	}
	var delta WatchDelta
	for _, it := range curr.Urgent {
		if !prevUrgent[it.ID] {
			delta.NewUrgent = append(delta.NewUrgent, it)
		}
	}

	prevIDs := make(map[string]bool, len(prev.Items))
	for _, it := range prev.Items {
		prevIDs[it.ID] = true
	}
	currIDs := make(map[string]bool, len(curr.Items))
	for _, it := range curr.Items {
		currIDs[it.ID] = true
	}
	for id := range prevIDs {
		if !currIDs[id] {
			delta.Resolved = append(delta.Resolved, id)
		}
	}
	sort.Strings(delta.Resolved)

	type findKey struct{ id, rule, loc string }
	prevFindings := make(map[findKey]bool, len(prev.Findings))
	for _, f := range prev.Findings {
		prevFindings[findKey{f.MsgID, f.Rule, f.Location}] = true
	}
	for _, f := range curr.Findings {
		if !prevFindings[findKey{f.MsgID, f.Rule, f.Location}] {
			delta.NewFindings = append(delta.NewFindings, f)
		}
	}
	return delta
}

// RenderDelta writes one timestamped batch of delta lines to w.
func RenderDelta(w io.Writer, at time.Time, delta WatchDelta) {
	ts := at.Format("15:04:05")
	for _, it := range delta.NewUrgent {
		re := it.Meta.Re
		if re == "" {
			re = "-"
		}
		fmt.Fprintf(w, "[%s] + urgent  %-13s %-8s re: %s\n", ts, it.Box, orDash(it.Meta.Type), re)
	}
	for _, id := range delta.Resolved {
		fmt.Fprintf(w, "[%s] - resolved %s\n", ts, id)
	}
	for _, f := range delta.NewFindings {
		fmt.Fprintf(w, "[%s] ! finding  %-13s %-24s %-12s %s\n", ts, f.Box, f.Rule, f.Location, f.Redacted)
	}
}
