package provider

import (
	"errors"
	"strings"
	"testing"

	"github.com/Afterlife8191/veil-public/internal/coordinator/model"
)

func TestOutcomeAttemptState(t *testing.T) {
	cases := []struct {
		outcome Outcome
		want    model.AttemptState
		wantErr bool
	}{
		{OutcomeSuccess, model.AttemptCompleted, false},
		{OutcomeBlocked, model.AttemptBlocked, false},
		{OutcomeFailed, model.AttemptFailed, false},
		{OutcomeCancelled, model.AttemptCancelled, false},
		{Outcome("interrupted"), "", true},
		{Outcome(""), "", true},
	}
	for _, tc := range cases {
		t.Run(string(tc.outcome), func(t *testing.T) {
			got, err := tc.outcome.AttemptState()
			if tc.wantErr {
				if err == nil {
					t.Fatalf("want error for outcome %q, got %q", tc.outcome, got)
				}
				return
			}
			if err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
			if got != tc.want {
				t.Fatalf("outcome %q mapped to %q, want %q", tc.outcome, got, tc.want)
			}
		})
	}
}

// An adapter must never be able to conclude that Veil lost certainty about a
// turn: interrupted is a coordinator conclusion. This asserts the
// mapping has no path to it rather than trusting the switch to stay that way.
func TestOutcomeNeverMapsToInterrupted(t *testing.T) {
	for _, o := range outcomes {
		got, err := o.AttemptState()
		if err != nil {
			t.Fatalf("outcome %q: %v", o, err)
		}
		if got == model.AttemptInterrupted {
			t.Fatalf("outcome %q maps to interrupted; only the coordinator may reach that state", o)
		}
	}
}

func TestTurnResultValidate(t *testing.T) {
	final := &FinalOutput{Message: "done"}
	cases := []struct {
		name    string
		result  TurnResult
		wantErr string
	}{
		{
			name:   "success with parsed final",
			result: TurnResult{Outcome: OutcomeSuccess, ProviderSessionID: "s-1", Final: final, Text: "done"},
		},
		{
			name: "success with malformed text",
			result: TurnResult{
				Outcome: OutcomeSuccess, ProviderSessionID: "s-1",
				Text: "not json", MalformedReason: "schema violation",
			},
		},
		{
			name:    "success without a session",
			result:  TurnResult{Outcome: OutcomeSuccess, Final: final},
			wantErr: "must report the provider session",
		},
		{
			name:    "success with neither output nor reason",
			result:  TurnResult{Outcome: OutcomeSuccess, ProviderSessionID: "s-1"},
			wantErr: "gave no reason",
		},
		{
			name: "success carrying a failure",
			result: TurnResult{
				Outcome: OutcomeSuccess, ProviderSessionID: "s-1", Final: final,
				Failure: &Failure{Class: FailurePermanent},
			},
			wantErr: "carries no failure",
		},
		{
			name:    "both parsed and malformed",
			result:  TurnResult{Outcome: OutcomeSuccess, ProviderSessionID: "s-1", Final: final, MalformedReason: "x"},
			wantErr: "cannot both parse a final output and report it malformed",
		},
		{
			name:    "failure without a description",
			result:  TurnResult{Outcome: OutcomeFailed},
			wantErr: "must describe its failure",
		},
		{
			name:   "blocked with a failure",
			result: TurnResult{Outcome: OutcomeBlocked, Failure: &Failure{Class: FailurePermanent, Code: "tool_denied"}},
		},
		{
			name:    "unknown outcome",
			result:  TurnResult{Outcome: "weird", Failure: &Failure{}},
			wantErr: "provider outcome",
		},
		{
			name: "session id that could be parsed as a flag",
			result: TurnResult{
				Outcome: OutcomeSuccess, ProviderSessionID: "-rf", Final: final,
			},
			wantErr: "provider session id must match",
		},
		{
			name: "invalid final output",
			result: TurnResult{
				Outcome: OutcomeSuccess, ProviderSessionID: "s-1",
				Final: &FinalOutput{Message: " "},
			},
			wantErr: "must not be empty",
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			err := tc.result.Validate()
			if tc.wantErr == "" {
				if err != nil {
					t.Fatalf("unexpected error: %v", err)
				}
				return
			}
			if err == nil {
				t.Fatalf("want error containing %q, got nil", tc.wantErr)
			}
			if !strings.Contains(err.Error(), tc.wantErr) {
				t.Fatalf("error %q does not contain %q", err, tc.wantErr)
			}
		})
	}
}

func TestFailureRetryable(t *testing.T) {
	cases := []struct {
		name string
		f    *Failure
		want bool
	}{
		{"nil is not retryable", nil, false},
		{"transient before any tool", &Failure{Class: FailureTransient}, true},
		{"transient after a tool ran", &Failure{Class: FailureTransient, ToolObserved: true}, false},
		{"permanent", &Failure{Class: FailurePermanent}, false},
		{"quota", &Failure{Class: FailureQuota}, false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := tc.f.Retryable(); got != tc.want {
				t.Fatalf("Retryable() = %v, want %v", got, tc.want)
			}
		})
	}
}

func TestCapabilitiesUnavailable(t *testing.T) {
	full := Capabilities{
		Transport: model.TransportResumable, Confinement: model.ConfinementProviderPolicy,
		AuthClass: model.AuthSubscription, StructuredOutput: true, Resume: true,
		ModelSelection: true, EffortSelection: true,
	}
	cases := []struct {
		name       string
		caps       Capabilities
		wantModel  bool
		wantEffort bool
		wantSubstr []string
	}{
		{name: "fully capable", caps: full},
		{
			name: "api key auth is not subscription",
			caps: func() Capabilities { c := full; c.AuthClass = model.AuthUnsupported; return c }(),
			wantSubstr: []string{
				"provider authentication is unsupported",
			},
		},
		{
			name:       "logged out",
			caps:       func() Capabilities { c := full; c.AuthClass = model.AuthLoggedOut; return c }(),
			wantSubstr: []string{"provider authentication is logged-out"},
		},
		{
			name:       "no structured output",
			caps:       func() Capabilities { c := full; c.StructuredOutput = false; return c }(),
			wantSubstr: []string{"final-output schema"},
		},
		{
			name:       "no resume",
			caps:       func() Capabilities { c := full; c.Resume = false; return c }(),
			wantSubstr: []string{"resume a session by ID"},
		},
		{
			name:       "model pinned but unsupported",
			caps:       func() Capabilities { c := full; c.ModelSelection = false; return c }(),
			wantModel:  true,
			wantSubstr: []string{"pins a model"},
		},
		{
			name:       "model unsupported but not pinned adds no requirement",
			caps:       func() Capabilities { c := full; c.ModelSelection = false; return c }(),
			wantModel:  false,
			wantSubstr: nil,
		},
		{
			name:       "effort pinned but unsupported",
			caps:       func() Capabilities { c := full; c.EffortSelection = false; return c }(),
			wantEffort: true,
			wantSubstr: []string{"pins an effort level"},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got := tc.caps.Unavailable(tc.wantModel, tc.wantEffort)
			if len(tc.wantSubstr) == 0 {
				if len(got) != 0 {
					t.Fatalf("want dispatchable, got reasons %v", got)
				}
				return
			}
			if len(got) != len(tc.wantSubstr) {
				t.Fatalf("got %d reasons %v, want %d", len(got), got, len(tc.wantSubstr))
			}
			for i, want := range tc.wantSubstr {
				if !strings.Contains(got[i], want) {
					t.Fatalf("reason %d = %q, want it to contain %q", i, got[i], want)
				}
			}
		})
	}
}

func TestRegistryAdapter(t *testing.T) {
	reg := Registry{model.ProviderClaude: nil}
	if _, err := reg.Adapter(model.ProviderClaude); !errors.Is(err, ErrUnsupported) {
		t.Fatalf("a nil registered adapter must refuse, got %v", err)
	}
	if _, err := reg.Adapter(model.ProviderCodex); !errors.Is(err, ErrUnsupported) {
		t.Fatalf("an unregistered provider must refuse, got %v", err)
	}
}
