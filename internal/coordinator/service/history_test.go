package service

import (
	"context"
	"fmt"
	"testing"

	"github.com/Afterlife8191/veil-public/internal/coordinator/model"
	"github.com/Afterlife8191/veil-public/internal/coordinator/store"
)

// seedHistory registers a channel and appends n messages to it.
//
// It writes through the store rather than through a use case because the daemon layer ships
// no message-write endpoint on purpose (see the scope note on this package),
// and inventing one for a test would prove something the product does not do.
func seedHistory(t *testing.T, c *Coordinator, n int) model.Channel {
	t.Helper()
	ctx := context.Background()
	ch, _, err := c.CreateChannel(ctx, CreateChannelRequest{
		Name: "history", Root: t.TempDir(), Key: "seed-history",
	})
	if err != nil {
		t.Fatal(err)
	}
	for i := range n {
		if _, _, err := c.store.AppendMessage(ctx, store.AppendMessageRequest{
			ChannelID:  ch.ID,
			Kind:       model.MessageChat,
			AuthorType: model.AuthorHuman,
			Body:       fmt.Sprintf("message %d", i),
		}); err != nil {
			t.Fatal(err)
		}
	}
	return ch
}

// TestHistoryReportsHasMoreFromEvidence is the an earlier review at the layer that
// owns the answer.
//
// The page size alone cannot distinguish an exactly-full final page from a
// truncated one, and the old code guessed from it. Each case below fixes one
// relationship between the message count and the requested limit, and the
// interesting one is "exactly the limit": a full page with nothing behind it
// used to advertise more history than existed.
func TestHistoryReportsHasMoreFromEvidence(t *testing.T) {
	c := newCoordinator(t, Options{})
	const total = 10
	ch := seedHistory(t, c, total)

	for _, tc := range []struct {
		name     string
		limit    int
		wantLen  int
		wantMore bool
	}{
		{"fewer messages than the limit", 25, total, false},
		{"exactly as many messages as the limit", total, total, false},
		{"more messages than the limit", 4, 4, true},
		{"an unset limit takes the default", 0, total, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			page, err := c.History(context.Background(), ch.ID, 0, tc.limit)
			if err != nil {
				t.Fatal(err)
			}
			if len(page.Messages) != tc.wantLen {
				t.Errorf("page size = %d, want %d", len(page.Messages), tc.wantLen)
			}
			if page.HasMore != tc.wantMore {
				t.Errorf("HasMore = %v, want %v", page.HasMore, tc.wantMore)
			}
		})
	}
}

// TestHistoryAboveTheCapStillReportsMore is the other half of B5: a limit over
// the cap was clamped by the service and then compared against the caller's
// original number, so a full page of 500 looked short and the envelope said
// the history had ended when 501 messages existed.
func TestHistoryAboveTheCapStillReportsMore(t *testing.T) {
	c := newCoordinator(t, Options{})
	ch := seedHistory(t, c, maxLimit+1)

	page, err := c.History(context.Background(), ch.ID, 0, maxLimit*20)
	if err != nil {
		t.Fatal(err)
	}
	if len(page.Messages) != maxLimit {
		t.Fatalf("page size = %d, want the cap of %d", len(page.Messages), maxLimit)
	}
	if !page.HasMore {
		t.Fatal("a page clamped to the cap reported that no older messages exist")
	}
}

// TestHistoryWalksBackWithoutGapsOrRepeats follows the cursor the way a client
// does. Truthful has_more is only useful if the position it hands back lands
// exactly where the page ended.
func TestHistoryWalksBackWithoutGapsOrRepeats(t *testing.T) {
	c := newCoordinator(t, Options{})
	const total = 17
	ch := seedHistory(t, c, total)

	ctx := context.Background()
	seen := map[int64]bool{}
	before := int64(0)
	for pages := 0; ; pages++ {
		if pages > total {
			t.Fatal("pagination did not terminate")
		}
		page, err := c.History(ctx, ch.ID, before, 5)
		if err != nil {
			t.Fatal(err)
		}
		for _, m := range page.Messages {
			if seen[m.Seq] {
				t.Fatalf("sequence %d returned twice", m.Seq)
			}
			seen[m.Seq] = true
		}
		if !page.HasMore {
			break
		}
		// The oldest sequence in the page is the next `before`, and the page
		// must be non-empty for that to exist.
		if len(page.Messages) == 0 {
			t.Fatal("HasMore was set on an empty page, leaving no cursor to follow")
		}
		before = page.Messages[0].Seq
	}
	if len(seen) != total {
		t.Fatalf("walked %d of %d messages", len(seen), total)
	}
}
