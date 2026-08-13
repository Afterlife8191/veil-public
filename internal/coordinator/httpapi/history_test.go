package httpapi

import (
	"encoding/json"
	"fmt"
	"net/http"
	"strconv"
	"testing"
)

// historyPage requests one page and returns the messages with the envelope's
// page descriptor.
func (f *fixture) historyPage(ref string, before int64, limit int) ([]MessageView, PageInfo) {
	f.t.Helper()
	path := fmt.Sprintf("/v1/channels/%s/messages?limit=%d", ref, limit)
	if before > 0 {
		path += "&before=" + strconv.FormatInt(before, 10)
	}
	resp, body := f.ownerCall(http.MethodGet, path, nil, "")
	if resp.StatusCode != http.StatusOK {
		f.t.Fatalf("history: status %d (%s)", resp.StatusCode, body)
	}
	var envelope struct {
		Data []MessageView `json:"data"`
		Page PageInfo      `json:"page"`
	}
	if err := json.Unmarshal(body, &envelope); err != nil {
		f.t.Fatalf("decode history envelope: %v (%s)", err, body)
	}
	return envelope.Data, envelope.Page
}

// TestHistoryEnvelopeIsTruthful is the transport half of the an earlier review.
//
// The handler used to derive has_more by comparing the returned count with the
// caller's own limit, which is wrong in two directions at once: an exactly-full
// final page claimed more history than existed, and a limit above the service's
// cap came back clamped, looked short, and claimed the history had ended.
func TestHistoryEnvelopeIsTruthful(t *testing.T) {
	f := newFixture(t, Options{})
	ch := f.createChannel("history")
	const total = 6
	for i := range total {
		f.appendMessage(ch.ID, fmt.Sprintf("message %d", i))
	}

	t.Run("an exactly full final page ends the walk", func(t *testing.T) {
		messages, page := f.historyPage(ch.ID, 0, total)
		if len(messages) != total {
			t.Fatalf("page size = %d, want %d", len(messages), total)
		}
		if page.HasMore {
			t.Error("has_more is set on a page that returned the entire history")
		}
		if page.NextCursor != "" {
			t.Errorf("next_cursor = %q on a final page, want empty", page.NextCursor)
		}
	})

	t.Run("a truncated page hands back a usable cursor", func(t *testing.T) {
		messages, page := f.historyPage(ch.ID, 0, 4)
		if len(messages) != 4 || !page.HasMore {
			t.Fatalf("page = %d messages, has_more %v; want 4 and true", len(messages), page.HasMore)
		}
		before, err := strconv.ParseInt(page.NextCursor, 10, 64)
		if err != nil {
			t.Fatalf("next_cursor %q is not a sequence: %v", page.NextCursor, err)
		}
		if before != messages[0].Seq {
			t.Fatalf("next_cursor = %d, want the oldest sequence in the page %d",
				before, messages[0].Seq)
		}
		rest, restPage := f.historyPage(ch.ID, before, 4)
		if len(rest) != total-4 {
			t.Fatalf("second page = %d messages, want %d", len(rest), total-4)
		}
		if restPage.HasMore {
			t.Error("has_more is set on the last page of the walk")
		}
	})

}

// TestHistoryAboveTheCapReportsMoreOverTheWire pins B5's other direction where
// a client actually observes it.
//
// The service clamps a limit above its cap; the handler used to compare the
// clamped page against the caller's unclamped number, decide it was short, and
// report that the history had ended. A client walking backwards would have
// stopped there and silently omitted everything older. The cap is deliberately
// not named here — this asserts the envelope agrees with the page, whatever the
// service's ceiling happens to be.
func TestHistoryAboveTheCapReportsMoreOverTheWire(t *testing.T) {
	f := newFixture(t, Options{})
	ch := f.createChannel("deep")

	const requested = 10_000
	// Enough that any sane cap truncates the page, without making the test slow.
	for i := range 501 {
		f.appendMessageWithoutNotify(ch.ID, fmt.Sprintf("message %d", i))
	}

	messages, page := f.historyPage(ch.ID, 0, requested)
	if len(messages) >= requested {
		t.Fatalf("page of %d messages was not clamped; this test proves nothing", len(messages))
	}
	if !page.HasMore {
		t.Fatal("a clamped page reported that no older messages exist")
	}
	if page.NextCursor == "" {
		t.Fatal("a page with more behind it handed back no cursor")
	}
}
