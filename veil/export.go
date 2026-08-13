package veil

import (
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strings"
)

// Export copies archived messages into a committable bundle under outDir,
// preserving the <YYYY-MM>/ layout, and writes an INDEX.md digest. When since
// is non-empty (a "YYYY-MM" string), only months >= since are included. It is
// idempotent: re-running refreshes the bundle without touching live inboxes.
// Returns the number of messages exported.
func Export(root, outDir, since string) (int, error) {
	archiveDir := filepath.Join(root, "archive")
	months, err := os.ReadDir(archiveDir)
	if err != nil {
		if os.IsNotExist(err) {
			return 0, nil
		}
		return 0, err
	}

	type entry struct {
		month string
		id    string
		meta  Meta
	}
	var digest []entry
	count := 0

	for _, mo := range months {
		if !mo.IsDir() {
			continue
		}
		month := mo.Name()
		if since != "" && month < since {
			continue
		}
		msgs, err := os.ReadDir(filepath.Join(archiveDir, month))
		if err != nil {
			return 0, err
		}
		for _, msg := range msgs {
			if msg.IsDir() || !strings.HasSuffix(msg.Name(), ".md") {
				continue
			}
			src := filepath.Join(archiveDir, month, msg.Name())
			data, err := os.ReadFile(src)
			if err != nil {
				return 0, err
			}
			dst := filepath.Join(outDir, month, msg.Name())
			if err := atomicWrite(dst, string(data)); err != nil {
				return 0, err
			}
			meta, _ := ParseMessage(string(data))
			digest = append(digest, entry{month, IDFromName(msg.Name()), meta})
			count++
		}
	}

	sort.SliceStable(digest, func(i, j int) bool { return digest[i].id < digest[j].id })
	var b strings.Builder
	b.WriteString("# Veil communication audit\n\n")
	if since != "" {
		fmt.Fprintf(&b, "Range: since %s. ", since)
	}
	fmt.Fprintf(&b, "%d message(s).\n\n", count)
	b.WriteString("| month | from | to | type | re | id |\n")
	b.WriteString("|---|---|---|---|---|---|\n")
	for _, e := range digest {
		fmt.Fprintf(&b, "| %s | %s | %s | %s | %s | %s |\n",
			e.month, e.meta.From, e.meta.To, e.meta.Type, e.meta.Re, e.id)
	}
	if err := atomicWrite(filepath.Join(outDir, "INDEX.md"), b.String()); err != nil {
		return 0, err
	}
	return count, nil
}
