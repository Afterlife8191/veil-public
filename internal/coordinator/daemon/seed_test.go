package daemon

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"os"
	"testing"
	"time"

	"github.com/Afterlife8191/veil-public/internal/coordinator/model"
	"github.com/Afterlife8191/veil-public/internal/coordinator/paths"
	"github.com/Afterlife8191/veil-public/internal/coordinator/store"
)

// openSeedStore opens a second handle on the running coordinator's database.
//
// The daemon layer ships no endpoint that creates a message, a binding, or a job — those are
// The domain layer's and the scheduler's, with the policy that has to guard them — so a test that needs
// pre-existing work writes it the way those milestones will. Sharing the
// database file rather than the coordinator's handle is safe here because
// SQLite serializes writers and the coordinator is idle during seeding.
func openSeedStore(t *testing.T, p paths.Paths) *store.Store {
	t.Helper()
	s, err := store.OpenWith(context.Background(), store.Options{Path: p.DB})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { s.Close() })
	return s
}

// seedMessages appends chat messages to a channel.
func seedMessages(t *testing.T, p paths.Paths, channelID string, bodies ...string) {
	t.Helper()
	s := openSeedStore(t, p)
	id := parseID(t, channelID)
	for _, body := range bodies {
		if _, _, err := s.AppendMessage(context.Background(), store.AppendMessageRequest{
			ChannelID:  id,
			Kind:       model.MessageChat,
			AuthorType: model.AuthorHuman,
			Body:       body,
		}); err != nil {
			t.Fatal(err)
		}
	}
}

// seedQueuedJob creates a binding and a mention that resolves to a queued job,
// and returns the channel's jobs.
func seedQueuedJob(t *testing.T, p paths.Paths, channelID string) []model.Job {
	t.Helper()
	ctx := context.Background()
	s := openSeedStore(t, p)
	id := parseID(t, channelID)

	binding, _, err := s.CreateBinding(ctx, store.CreateBindingRequest{
		ChannelID:  id,
		Role:       "builder",
		Provider:   model.ProviderClaude,
		Executable: "/usr/bin/false",
		Transport:  model.TransportResumable,
		Config: store.ConfigRevisionFields{
			Profile:              model.ProfileObserve,
			InstructionsSnapshot: "seed",
			InstructionsDigest:   digestOf("seed"),
			InstructionsSource:   "test",
		},
	})
	if err != nil {
		t.Fatal(err)
	}

	res, _, err := s.AppendMessage(ctx, store.AppendMessageRequest{
		ChannelID:  id,
		Kind:       model.MessageChat,
		AuthorType: model.AuthorHuman,
		Body:       "@builder take this",
		Mentions: []store.MentionRequest{{
			TargetRole:        binding.Role,
			Task:              "take this",
			RequestedPriority: model.PriorityNormal,
			EffectivePriority: model.PriorityNormal,
			Resolution:        model.ResolutionResolved,
			BindingID:         binding.ID,
			JobState:          model.JobQueued,
		}},
	})
	if err != nil {
		t.Fatal(err)
	}
	if len(res.Jobs) != 1 {
		t.Fatalf("seeded %d jobs, want 1", len(res.Jobs))
	}
	return res.Jobs
}

func parseID(t *testing.T, s string) model.ID {
	t.Helper()
	id, err := model.ParseID(s)
	if err != nil {
		t.Fatal(err)
	}
	return id
}

func digestOf(s string) string {
	sum := sha256.Sum256([]byte(s))
	return hex.EncodeToString(sum[:])
}

// fileDigest hashes a file, for "this did not change" assertions.
func fileDigest(t *testing.T, path string) string {
	t.Helper()
	b, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	sum := sha256.Sum256(b)
	return hex.EncodeToString(sum[:])
}

// waitFor polls cond until it holds or the deadline passes.
func waitFor(t *testing.T, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(20 * time.Second)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(2 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for %s", what)
}
