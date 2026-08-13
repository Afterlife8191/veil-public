package model

import (
	"errors"
	"strings"
	"testing"
)

// checkEnum asserts the shared contract every enum in this package must hold:
// each declared value round-trips, the set has no duplicates, and anything
// undeclared — including case variants and whitespace-padded forms — is
// rejected. Loose parsing here would let an unexpected value reach a CHECK
// constraint or, worse, a comparison that silently falls through to a default.
func checkEnum[T ~string](t *testing.T, name string, values []T, parse func(string) (T, error), valid func(T) bool) {
	t.Helper()
	t.Run(name, func(t *testing.T) {
		seen := map[T]bool{}
		for _, v := range values {
			if seen[v] {
				t.Errorf("%s: duplicate declared value %q", name, v)
			}
			seen[v] = true

			if v == "" {
				t.Errorf("%s: empty string must not be a declared value", name)
			}
			got, err := parse(string(v))
			if err != nil {
				t.Errorf("%s: declared value %q failed its own parser: %v", name, v, err)
			}
			if got != v {
				t.Errorf("%s: parse(%q) = %q, want round trip", name, v, got)
			}
			if !valid(v) {
				t.Errorf("%s: declared value %q reports Valid() = false", name, v)
			}
		}

		sample := string(values[0])
		bad := []string{
			"",
			"bogus",
			strings.ToUpper(sample),
			strings.ToUpper(sample[:1]) + sample[1:], // capitalized
			" " + sample,
			sample + " ",
			sample + "\n",
			sample + "\x00",
		}
		for _, b := range bad {
			if _, err := parse(b); err == nil {
				t.Errorf("%s: parse(%q) accepted an undeclared value", name, b)
			} else if !errors.Is(err, ErrInvalidEnum) {
				t.Errorf("%s: parse(%q) error = %v, want ErrInvalidEnum", name, b, err)
			}
			if valid(T(b)) {
				t.Errorf("%s: Valid(%q) = true, want false", name, b)
			}
		}
	})
}

func TestEnums(t *testing.T) {
	checkEnum(t, "dispatch mode", DispatchModes, ParseDispatchMode, DispatchMode.Valid)
	checkEnum(t, "channel lifecycle", ChannelLifecycles, ParseChannelLifecycle, ChannelLifecycle.Valid)
	checkEnum(t, "author type", AuthorTypes, ParseAuthorType, AuthorType.Valid)
	checkEnum(t, "message kind", MessageKinds, ParseMessageKind, MessageKind.Valid)
	checkEnum(t, "message origin", MessageOrigins, ParseMessageOrigin, MessageOrigin.Valid)
	checkEnum(t, "priority", Priorities, ParsePriority, Priority.Valid)
	checkEnum(t, "mention resolution", MentionResolutions, ParseMentionResolution, MentionResolution.Valid)
	checkEnum(t, "chain state", ChainStates, ParseChainState, ChainState.Valid)
	checkEnum(t, "job kind", JobKinds, ParseJobKind, JobKind.Valid)
	checkEnum(t, "quarantine cause", QuarantineCauses, ParseQuarantineCause, QuarantineCause.Valid)
	checkEnum(t, "job state", JobStates, ParseJobState, JobState.Valid)
	checkEnum(t, "job event kind", JobEventKinds, ParseJobEventKind, JobEventKind.Valid)
	checkEnum(t, "attempt state", AttemptStates, ParseAttemptState, AttemptState.Valid)
	checkEnum(t, "attempt event kind", AttemptEventKinds, ParseAttemptEventKind, AttemptEventKind.Valid)
	checkEnum(t, "provider", Providers, ParseProvider, Provider.Valid)
	checkEnum(t, "transport", Transports, ParseTransport, Transport.Valid)
	checkEnum(t, "permission profile", PermissionProfiles, ParsePermissionProfile, PermissionProfile.Valid)
	checkEnum(t, "confinement label", ConfinementLabels, ParseConfinementLabel, ConfinementLabel.Valid)
	checkEnum(t, "auth class", AuthClasses, ParseAuthClass, AuthClass.Valid)
	checkEnum(t, "worker state", WorkerStates, ParseWorkerState, WorkerState.Valid)
	checkEnum(t, "finding confidence", FindingConfidences, ParseFindingConfidence, FindingConfidence.Valid)
	checkEnum(t, "finding disposition", FindingDispositions, ParseFindingDisposition, FindingDisposition.Valid)
}

// TestNoUnrestrictedProfile pins the design: there is deliberately no
// built-in unrestricted profile. Dangerous provider bypass flags require an
// explicit custom profile plus interactive human confirmation.
func TestNoUnrestrictedProfile(t *testing.T) {
	for _, forbidden := range []string{"unrestricted", "bypass", "yolo", "dangerous"} {
		if _, err := ParsePermissionProfile(forbidden); err == nil {
			t.Errorf("permission profile %q must not exist", forbidden)
		}
	}
}

// TestOnlySubscriptionIsDispatchable pins the Owner's 2026-07-22 decision:
// Veil refuses rather than falling back to any other auth class.
func TestOnlySubscriptionIsDispatchable(t *testing.T) {
	for _, c := range AuthClasses {
		want := c == AuthSubscription
		if got := c.Dispatchable(); got != want {
			t.Errorf("%s.Dispatchable() = %v, want %v", c, got, want)
		}
	}
}

func TestMentionResolutionCreatesJob(t *testing.T) {
	want := map[MentionResolution]bool{
		ResolutionResolved:          true,
		ResolutionQuarantinedPolicy: true,
		ResolutionQuarantinedLimit:  true,

		// These create no job at all; the mention stays visible with a
		// reason (acceptance scenario 11).
		ResolutionUnknownRole:     false,
		ResolutionDisabledBinding: false,
		ResolutionCrossChannel:    false,
		ResolutionSelfMention:     false,
	}
	if len(want) != len(MentionResolutions) {
		t.Fatalf("test covers %d resolutions, package declares %d", len(want), len(MentionResolutions))
	}
	for _, r := range MentionResolutions {
		if got := r.CreatesJob(); got != want[r] {
			t.Errorf("%s.CreatesJob() = %v, want %v", r, got, want[r])
		}
	}
}
