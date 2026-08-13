package veil

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"time"
)

// States a message file can occupy, in lifecycle order.
const (
	StateNew = "new"
	StateCur = "cur"
)

// Item is a message located in a box, with its parsed metadata.
type Item struct {
	ID    string
	Box   string
	State string
	Path  string
	Meta  Meta
}

func inboxDir(root, box, state string) string {
	return filepath.Join(root, "inbox", box, state)
}

// Send writes a message to the recipient box's new/ directory and returns its
// id. The slug is derived from the artifact (re) or the first words of the body.
// Recipient box and sender are validated as safe path/filename components.
func Send(root string, m Meta, body string) (string, error) {
	if m.To == "" {
		return "", errors.New("send: --to is required")
	}
	if err := ValidateName("recipient", m.To); err != nil {
		return "", err
	}
	if err := ValidateName("sender", m.From); err != nil {
		return "", err
	}
	if strings.TrimSpace(body) == "" {
		return "", errors.New("send: empty message body")
	}
	if m.Created == "" {
		m.Created = time.Now().Format("2006-01-02T15:04:05")
	}
	slugSrc := m.Re
	if slugSrc == "" {
		slugSrc = firstWords(body, 6)
	}
	slug := Slugify(slugSrc, 40)
	content := BuildMessage(m, body)
	// Create-exclusive with retry: never overwrite an existing id.
	for attempt := 0; attempt < 8; attempt++ {
		name := Filename(m.From, m.Type, slug, time.Now())
		dest := filepath.Join(inboxDir(root, m.To, StateNew), name)
		err := writeNew(dest, content)
		if errors.Is(err, os.ErrExist) {
			continue
		}
		if err != nil {
			return "", err
		}
		return IDFromName(name), nil
	}
	return "", errors.New("send: could not allocate a unique message id")
}

func firstWords(s string, n int) string {
	fields := strings.Fields(s)
	if len(fields) > n {
		fields = fields[:n]
	}
	return strings.Join(fields, " ")
}

// List returns the messages in the given boxes and states, sorted urgent-first
// then chronologically (by id). Box names are validated as safe path components
// so a crafted identity cannot read outside .veil/.
func List(root string, boxes, states []string) ([]Item, error) {
	var items []Item
	for _, box := range boxes {
		if err := ValidateName("box", box); err != nil {
			return nil, err
		}
		for _, state := range states {
			entries, err := os.ReadDir(inboxDir(root, box, state))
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
				path := filepath.Join(inboxDir(root, box, state), e.Name())
				data, err := os.ReadFile(path)
				if err != nil {
					// Concurrently moved by another reader; skip it.
					if os.IsNotExist(err) {
						continue
					}
					return nil, err
				}
				meta, _ := ParseMessage(string(data))
				items = append(items, Item{
					ID: IDFromName(e.Name()), Box: box, State: state,
					Path: path, Meta: meta,
				})
			}
		}
	}
	sort.SliceStable(items, func(i, j int) bool {
		ui, uj := items[i].Meta.Priority == "urgent", items[j].Meta.Priority == "urgent"
		if ui != uj {
			return ui // urgent first
		}
		return items[i].ID < items[j].ID // chronological
	})
	return items, nil
}

// Find locates a message by exact id or unique prefix across the new/ and cur/
// states of the given boxes.
func Find(root string, boxes []string, idOrPrefix string) (Item, error) {
	all, err := List(root, boxes, []string{StateNew, StateCur})
	if err != nil {
		return Item{}, err
	}
	var prefixHits []Item
	for _, it := range all {
		if it.ID == idOrPrefix {
			return it, nil
		}
		if strings.HasPrefix(it.ID, idOrPrefix) {
			prefixHits = append(prefixHits, it)
		}
	}
	switch len(prefixHits) {
	case 0:
		return Item{}, fmt.Errorf("no message matching %q", idOrPrefix)
	case 1:
		return prefixHits[0], nil
	default:
		return Item{}, fmt.Errorf("ambiguous id %q matches %d messages; use a longer id", idOrPrefix, len(prefixHits))
	}
}

// Read returns a message's metadata and body, and — unless peek — moves it from
// new/ to cur/ (marking it read). The move is an atomic rename; if another
// reader already claimed it, os.ErrNotExist is returned.
func Read(root string, it Item, peek bool) (Meta, string, error) {
	data, err := os.ReadFile(it.Path)
	if err != nil {
		return Meta{}, "", err
	}
	meta, body := ParseMessage(string(data))
	if peek || it.State != StateNew {
		return meta, body, nil
	}
	dest := filepath.Join(inboxDir(root, it.Box, StateCur), filepath.Base(it.Path))
	if err := os.MkdirAll(filepath.Dir(dest), 0o755); err != nil {
		return meta, body, err
	}
	if err := os.Rename(it.Path, dest); err != nil {
		return meta, body, err
	}
	return meta, body, nil
}

// Done archives a message into archive/<YYYY-MM>/ via atomic rename.
func Done(root string, it Item) error {
	month := time.Now().Format("2006-01")
	dest := filepath.Join(root, "archive", month, filepath.Base(it.Path))
	if err := os.MkdirAll(filepath.Dir(dest), 0o755); err != nil {
		return err
	}
	return os.Rename(it.Path, dest)
}
