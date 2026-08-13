package main

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"

	"github.com/Afterlife8191/veil-public/internal/coordinator/client"
	"github.com/Afterlife8191/veil-public/internal/coordinator/model"
	"github.com/Afterlife8191/veil-public/internal/coordinator/paths"
)

// defaultChannelFile is where `veil channel use` records its selection.
//
// It is under the *config* directory, not the state directory: it is a
// preference, holds no project data beyond a channel name, and losing it costs
// one command to set again (the design, "non-secret configuration only").
const defaultChannelFile = "default-channel"

// resolveChannel implements the design's selection order: an explicit --channel, then
// the channel registered for the current project root, then the user's default.
//
// Ambiguity is an error rather than a guess. Every command this resolves for
// either posts to a channel or reconfigures one, and picking the wrong one is
// not the sort of mistake that announces itself — the message simply arrives
// somewhere else.
func resolveChannel(ctx context.Context, c *client.Client, explicit string) (string, error) {
	if explicit != "" {
		return explicit, nil
	}
	if name, err := channelForCurrentRoot(ctx, c); err != nil {
		return "", err
	} else if name != "" {
		return name, nil
	}
	if name, err := readDefaultChannel(); err != nil {
		return "", err
	} else if name != "" {
		return name, nil
	}
	return "", errors.New("no channel selected: pass --channel, run this from a registered " +
		"project root, or set a default with `veil channel use <name>`")
}

// channelForCurrentRoot returns the channel registered for the working
// directory, or "" when none is.
//
// The comparison is against the canonical root the coordinator stored, so a
// subdirectory of a registered project resolves to its channel: an owner
// running `veil say` three directories deep means the project they are in.
func channelForCurrentRoot(ctx context.Context, c *client.Client) (string, error) {
	cwd, err := os.Getwd()
	if err != nil {
		return "", nil // not fatal: fall through to the recorded default
	}
	cwd, err = filepath.EvalSymlinks(cwd)
	if err != nil {
		return "", nil
	}

	channels, err := c.ListChannels(ctx)
	if err != nil {
		return "", err
	}
	best := ""
	bestLen := -1
	for _, ch := range channels {
		if !underRoot(cwd, ch.Root) {
			continue
		}
		// The deepest matching root wins, so a channel registered for a
		// subproject beats one registered for its parent.
		if len(ch.Root) > bestLen {
			best, bestLen = ch.Name, len(ch.Root)
		}
	}
	return best, nil
}

// underRoot reports whether path is root or inside it, comparing whole path
// segments so /projects/project-a-old does not match /projects/project-a.
func underRoot(path, root string) bool {
	if root == "" {
		return false
	}
	if path == root {
		return true
	}
	return strings.HasPrefix(path, strings.TrimSuffix(root, string(filepath.Separator))+string(filepath.Separator))
}

func defaultChannelPath() (string, error) {
	p, err := paths.Resolve()
	if err != nil {
		return "", err
	}
	return filepath.Join(p.ConfigDir, defaultChannelFile), nil
}

// readDefaultChannel returns the recorded default, or "" when none is set.
//
// A stored value is validated before use. The file is editable by hand, and an
// unvalidated name would travel into a URL path; treating it as untrusted input
// costs one check.
func readDefaultChannel() (string, error) {
	path, err := defaultChannelPath()
	if err != nil {
		return "", err
	}
	data, err := os.ReadFile(path)
	if errors.Is(err, os.ErrNotExist) {
		return "", nil
	}
	if err != nil {
		return "", err
	}
	name := strings.TrimSpace(string(data))
	if name == "" {
		return "", nil
	}
	if _, err := model.ParseName("default channel", name); err != nil {
		return "", fmt.Errorf("%s holds an invalid channel name: %w", path, err)
	}
	return name, nil
}

// writeDefaultChannel records the user's channel selection.
func writeDefaultChannel(name string) error {
	p, err := paths.Resolve()
	if err != nil {
		return err
	}
	if err := p.EnsureConfigDir(); err != nil {
		return err
	}
	path := filepath.Join(p.ConfigDir, defaultChannelFile)
	return os.WriteFile(path, []byte(name+"\n"), paths.FileMode)
}
