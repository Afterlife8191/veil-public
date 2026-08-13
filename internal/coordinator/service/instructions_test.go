package service

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/Afterlife8191/veil-public/internal/coordinator/model"
)

// awsFixture is a synthetic credential in the reviewed AWS format. It is the
// same value the say tests use, so a leak anywhere in the milestone greps the
// same way.
const awsFixture = "AKIAIOSFODNN7EXAMPLE"

// instructionsFile writes a role-instruction file and returns its path.
func instructionsFile(t *testing.T, body string) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "role.md")
	if err := os.WriteFile(path, []byte(body), 0o600); err != nil {
		t.Fatal(err)
	}
	return path
}

// assertNotInStorage is acceptance scenario 13's storage half, applied to the
// binding paths: the design requires the raw match never reach SQLite or its WAL, and
// the database file is the only place that can be checked rather than argued.
func assertNotInStorage(t *testing.T, c *Coordinator, secret string) {
	t.Helper()
	db := c.store.Path()
	for _, path := range []string{db, db + "-wal", db + "-shm"} {
		data, err := os.ReadFile(path)
		if errors.Is(err, os.ErrNotExist) {
			continue
		}
		if err != nil {
			t.Fatal(err)
		}
		if strings.Contains(string(data), secret) {
			t.Fatalf("the credential reached %s", filepath.Base(path))
		}
	}
}

// TestAddAgentRefusesInstructionsCarryingACredential is an earlier review.
//
// A role-instruction file is untrusted input that is stored verbatim and
// replayed into every prompt the binding runs under. Both write paths handed it
// to the store unscanned, so a credential in one reached SQLite and its WAL —
// the exact non-occurrence the design and the design require.
func TestAddAgentRefusesInstructionsCarryingACredential(t *testing.T) {
	ctx := context.Background()
	c := newCoordinator(t, Options{})
	ch, _, err := c.CreateChannel(ctx, CreateChannelRequest{Name: "project-a", Root: t.TempDir()})
	if err != nil {
		t.Fatal(err)
	}
	file := instructionsFile(t, "You are the builder.\nUse "+awsFixture+" for S3.\n")

	_, _, err = c.AddAgent(ctx, AddAgentRequest{
		ChannelID: ch.ID, Role: "builder", Provider: model.ProviderClaude,
		InstructionsFile: file, Key: "add-with-a-secret",
	})
	if !errors.Is(err, ErrRejected) {
		t.Fatalf("err = %v, want ErrRejected", err)
	}
	if strings.Contains(err.Error(), awsFixture) {
		t.Fatal("the rejection repeated the credential it refused")
	}

	bindings, err := c.ListAgents(ctx, ch.ID)
	if err != nil {
		t.Fatal(err)
	}
	if len(bindings) != 0 {
		t.Fatalf("a refused add created %d bindings", len(bindings))
	}
	assertNotInStorage(t, c, awsFixture)

	// The refusal is visible, redacted.
	findings, err := c.Findings(ctx, ch.ID, 0)
	if err != nil {
		t.Fatal(err)
	}
	if len(findings) != 1 {
		t.Fatalf("findings = %d, want 1", len(findings))
	}
	got := findings[0]
	if got.Rule != "secret/aws-access-key" || got.Disposition != model.DispositionReject {
		t.Fatalf("finding = %s/%s, want secret/aws-access-key/reject", got.Rule, got.Disposition)
	}
	if got.Location != "field:instructions" {
		t.Errorf("location = %q, want the field name", got.Location)
	}

	// The same file without the credential is accepted, so the gate refuses the
	// content and not the operation.
	clean := instructionsFile(t, "You are the builder.\n")
	if _, _, err := c.AddAgent(ctx, AddAgentRequest{
		ChannelID: ch.ID, Role: "builder", Provider: model.ProviderClaude,
		InstructionsFile: clean, Key: "add-clean",
	}); err != nil {
		t.Fatalf("a clean instructions file was refused: %v", err)
	}
}

// TestSetInstructionsRefusesACredential is the update path of the same finding.
// It matters separately: the binding already exists, so a bypass here rewrites
// a stored configuration rather than failing to create one.
func TestSetInstructionsRefusesACredential(t *testing.T) {
	ctx := context.Background()
	c := newCoordinator(t, Options{})
	ch, _, err := c.CreateChannel(ctx, CreateChannelRequest{Name: "project-a", Root: t.TempDir()})
	if err != nil {
		t.Fatal(err)
	}
	if _, _, err := c.AddAgent(ctx, AddAgentRequest{
		ChannelID: ch.ID, Role: "builder", Provider: model.ProviderClaude,
		InstructionsFile: instructionsFile(t, "be careful"), Key: "seed",
	}); err != nil {
		t.Fatal(err)
	}
	before, err := c.AgentStatus(ctx, ch.ID, "builder")
	if err != nil {
		t.Fatal(err)
	}

	_, _, err = c.SetInstructions(ctx, SetInstructionsRequest{
		ChannelID: ch.ID, Role: "builder", ResetSession: true,
		File: instructionsFile(t, "token: ghp_"+strings.Repeat("a", 36)+"\n"),
		Key:  "set-with-a-secret",
	})
	if !errors.Is(err, ErrRejected) {
		t.Fatalf("err = %v, want ErrRejected", err)
	}
	assertNotInStorage(t, c, "ghp_"+strings.Repeat("a", 36))

	after, err := c.AgentStatus(ctx, ch.ID, "builder")
	if err != nil {
		t.Fatal(err)
	}
	if after.Effective.ID != before.Effective.ID || after.Pending != nil {
		t.Fatal("a refused instruction change created a configuration revision")
	}
}

// TestARefusedInstructionChangeReplays: the refusal writes a finding, so it is
// a durable outcome and the design's replay contract covers it (an earlier review applied to the
// binding paths).
func TestARefusedInstructionChangeReplays(t *testing.T) {
	ctx := context.Background()
	c := newCoordinator(t, Options{})
	ch, _, err := c.CreateChannel(ctx, CreateChannelRequest{Name: "project-a", Root: t.TempDir()})
	if err != nil {
		t.Fatal(err)
	}
	req := AddAgentRequest{
		ChannelID: ch.ID, Role: "builder", Provider: model.ProviderClaude,
		InstructionsFile: instructionsFile(t, "key = "+awsFixture),
		Key:              "one-key-one-refusal",
	}

	_, replayed, first := c.AddAgent(ctx, req)
	if !errors.Is(first, ErrRejected) || replayed {
		t.Fatalf("first = (%v, replayed=%v)", first, replayed)
	}
	_, replayed, second := c.AddAgent(ctx, req)
	if !errors.Is(second, ErrRejected) {
		t.Fatalf("retry = %v, want the same refusal", second)
	}
	if !replayed {
		t.Error("the retry was not reported as a replay")
	}
	if second.Error() != first.Error() {
		t.Errorf("the retry answered differently:\n%v\n%v", first, second)
	}

	findings, err := c.Findings(ctx, ch.ID, 0)
	if err != nil {
		t.Fatal(err)
	}
	if len(findings) != 1 {
		t.Fatalf("findings = %d, want 1: the retry recorded the refusal again", len(findings))
	}
}

// TestReadInstructionsStopsAtTheLimit is an earlier review.
//
// The bound has to be enforced by the read, not after it. A check on an
// already-loaded snapshot leaves the daemon's own allocation open, so an
// oversized file turns a local configuration request into memory exhaustion —
// and a test that builds a file proportional to the rejected size cannot tell
// the two implementations apart.
//
// /dev/zero can: it is unbounded, so an unbounded read never returns. Reaching
// the assertion at all is the evidence.
func TestReadInstructionsStopsAtTheLimit(t *testing.T) {
	if _, err := os.Stat("/dev/zero"); err != nil {
		t.Skip("no /dev/zero to read without bound")
	}
	done := make(chan error, 1)
	go func() {
		_, _, err := readInstructions("/dev/zero", 4096)
		done <- err
	}()
	select {
	case err := <-done:
		if !errors.Is(err, ErrInvalidArgument) {
			t.Fatalf("err = %v, want ErrInvalidArgument", err)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("reading an unbounded file did not return: the limit is applied after the read")
	}
}

// TestReadInstructionsBoundary pins the edge the limit sits on, and that an
// accepted snapshot is digested from the bytes actually read.
func TestReadInstructionsBoundary(t *testing.T) {
	const limit = 64
	for _, tc := range []struct {
		name   string
		size   int
		accept bool
	}{
		{"under the limit", limit - 1, true},
		{"exactly the limit", limit, true},
		{"one byte over", limit + 1, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			body := strings.Repeat("x", tc.size)
			snapshot, digest, err := readInstructions(instructionsFile(t, body), limit)
			if !tc.accept {
				if !errors.Is(err, ErrInvalidArgument) {
					t.Fatalf("err = %v, want ErrInvalidArgument", err)
				}
				if snapshot != "" || digest != "" {
					t.Error("a refused file returned a snapshot or a digest")
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			if snapshot != body {
				t.Fatalf("snapshot is %d bytes, want %d", len(snapshot), tc.size)
			}
			sum := sha256.Sum256([]byte(body))
			if digest != hex.EncodeToString(sum[:]) {
				t.Error("the digest does not describe the bytes that were read")
			}
		})
	}
}

// TestOversizedInstructionsAreRefusedByTheApi keeps the end-to-end refusal, now
// that the size check lives in the reader: the channel's limit must still be the
// one that applies.
func TestOversizedInstructionsAreRefusedByTheApi(t *testing.T) {
	ctx := context.Background()
	c := newCoordinator(t, Options{})
	ch, _, err := c.CreateChannel(ctx, CreateChannelRequest{Name: "project-a", Root: t.TempDir()})
	if err != nil {
		t.Fatal(err)
	}
	oversized := strings.Repeat("x", ch.Limits.MaxContextBytes+1)

	_, _, err = c.AddAgent(ctx, AddAgentRequest{
		ChannelID: ch.ID, Role: "builder", Provider: model.ProviderClaude,
		InstructionsFile: instructionsFile(t, oversized), Key: "too-big",
	})
	if !errors.Is(err, ErrInvalidArgument) {
		t.Fatalf("err = %v, want ErrInvalidArgument for an oversized snapshot", err)
	}
	if !strings.Contains(err.Error(), "context limit") {
		t.Errorf("the error does not name the limit that refused it: %v", err)
	}
}
