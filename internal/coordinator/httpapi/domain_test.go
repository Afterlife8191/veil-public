package httpapi

import (
	"net/http"
	"strings"
	"testing"
)

// TestRejectedContentIsNotAnInternalError is a regression net for the defect
// the first end-to-end run found: service.ErrRejected fell through to the
// default branch of fail, so refusing a credential answered "internal error".
//
// That is the single worst error to render opaquely. The operator's message was
// discarded on purpose, they need to know why, and an internal error tells them
// to file a bug instead of removing the credential.
func TestRejectedContentIsNotAnInternalError(t *testing.T) {
	f := newFixture(t, Options{})
	f.seedAgent()

	const secret = "AKIAIOSFODNN7EXAMPLE"
	resp, body := f.ownerCall(http.MethodPost, "/v1/channels/probe/messages",
		SayBody{Body: "@builder deploy with " + secret}, "reject-1")

	if resp.StatusCode != http.StatusUnprocessableEntity {
		t.Fatalf("status = %d, want 422 (%s)", resp.StatusCode, body)
	}
	apiErr := f.decodeError(body)
	if apiErr.Code != CodeContentRejected {
		t.Fatalf("code = %q, want %q", apiErr.Code, CodeContentRejected)
	}
	if !strings.Contains(apiErr.Message, "secret/aws-access-key") {
		t.Errorf("message does not name the rule that refused it: %q", apiErr.Message)
	}
	// The refusal must not repeat what it refused, on any surface.
	for n := 9; n <= len(secret); n++ {
		for i := 0; i+n <= len(secret); i++ {
			if strings.Contains(string(body), secret[i:i+n]) {
				t.Fatalf("the rejection response carries a %d-character run of the credential", n)
			}
		}
	}

	// Nothing was stored, and the finding survives redacted.
	var messages []MessageView
	_, listBody := f.ownerCall(http.MethodGet, "/v1/channels/probe/messages", nil, "")
	f.decodeData(listBody, &messages)
	for _, m := range messages {
		if strings.Contains(m.Body, secret) {
			t.Fatal("the refused message reached the channel")
		}
	}

	var findings []FindingView
	_, findingBody := f.ownerCall(http.MethodGet, "/v1/channels/probe/findings", nil, "")
	f.decodeData(findingBody, &findings)
	if len(findings) != 1 {
		t.Fatalf("findings = %d, want 1", len(findings))
	}
	if findings[0].Disposition != "reject" || findings[0].MessageID != "" {
		t.Fatalf("finding = %+v, want a reject with no message", findings[0])
	}
}

// TestSayReportsEveryMentionOutcome: the wire carries the reason a mention
// created no job, not merely the absence of one.
func TestSayReportsEveryMentionOutcome(t *testing.T) {
	f := newFixture(t, Options{})
	f.seedAgent()

	var out SayView
	_, body := f.ownerCall(http.MethodPost, "/v1/channels/probe/messages",
		SayBody{Body: "@builder take it, @nobody are you there"}, "say-outcomes")
	f.decodeData(body, &out)

	if len(out.Mentions) != 2 {
		t.Fatalf("mentions = %d, want 2", len(out.Mentions))
	}
	byRole := map[string]MentionView{}
	for _, m := range out.Mentions {
		byRole[m.TargetRole] = m
	}
	if got := byRole["builder"]; got.Resolution != "resolved" || got.JobID == "" {
		t.Errorf("builder = %+v, want resolved with a job", got)
	}
	if got := byRole["nobody"]; got.Resolution != "unknown_role" {
		t.Errorf("nobody = %+v, want unknown_role", got)
	} else if got.ResolutionDetail == "" {
		t.Error("an unroutable mention carried no reason")
	} else if got.JobID != "" {
		t.Error("an unknown role produced a job")
	}
}

// TestBindingViewNeverCarriesTheSessionID: the provider session is opaque state
// owned by one binding, and nothing outside the adapter needs its value.
func TestBindingViewNeverCarriesTheSessionID(t *testing.T) {
	f := newFixture(t, Options{})
	f.seedAgent()

	_, body := f.ownerCall(http.MethodGet, "/v1/channels/probe/agents", nil, "")
	if strings.Contains(string(body), "session_id") {
		t.Fatalf("the agent listing exposes a session id field: %s", body)
	}
	var agents []BindingView
	f.decodeData(body, &agents)
	if len(agents) != 2 {
		t.Fatalf("agents = %d, want 2", len(agents))
	}
	for _, a := range agents {
		if a.HasSession {
			t.Errorf("%s reports a session before any turn has run", a.Role)
		}
	}
}
