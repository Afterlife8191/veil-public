package provider

import (
	"bytes"
	"encoding/json"
	"fmt"
	"strings"

	"github.com/Afterlife8191/veil-public/internal/coordinator/model"
)

// FinalOutputSchema is the JSON schema every turn's final result must satisfy.
//
// It lives here rather than in each adapter because it is a coordinator
// contract, not a provider detail: both CLIs are handed the same schema, and
// two copies would let one adapter drift into accepting a mention shape the
// other rejects. `additionalProperties: false` is deliberate — a provider that
// invents a field is telling us its idea of the contract differs from ours,
// and the design forbids guessing malformed output into an executable mention.
const FinalOutputSchema = `{
  "type": "object",
  "additionalProperties": false,
  "required": ["message"],
  "properties": {
    "message": {"type": "string"},
    "mentions": {
      "type": "array",
      "items": {
        "type": "object",
        "additionalProperties": false,
        "required": ["role", "task"],
        "properties": {
          "role": {"type": "string"},
          "task": {"type": "string"},
          "priority": {"type": "string", "enum": ["normal", "urgent"]}
        }
      }
    }
  }
}`

// MentionRules is the plain-language half of the same contract, delivered in
// the prompt envelope beside the schema.
//
// It states the rules an agent cannot discover from the schema: that a role may
// be named only once, that urgent is not an agent's to request, and that a
// mention it is not permitted to make is held rather than silently dropped. An
// agent that knows the rule can write a compliant result; one that does not
// produces work Veil then has to quarantine.
const MentionRules = `Mention rules:
- Name each role at most once. A duplicate target is rejected, not repeated.
- "priority" is optional and defaults to "normal". Only the human owner can
  create urgent work; an agent's request for "urgent" is recorded and then
  clamped to "normal".
- You may hand off only along the handoff edges this channel allows. A mention
  outside them still creates a visible job, held for the owner to release.
- Mentioning yourself is recorded and never dispatched.
- Put everything the reader needs in "task". The mentioned agent sees the
  channel, not your reasoning.`

// Mention is one routing target in a structured final result.
type Mention struct {
	Role model.Name `json:"role"`
	Task string     `json:"task"`
	// Priority is what the agent asked for. It is retained as the requested
	// priority and clamped to normal by policy, so the request stays visible.
	// Empty means normal.
	Priority model.Priority `json:"priority,omitempty"`
}

// FinalOutput is the parsed, schema-valid structured result of a turn.
type FinalOutput struct {
	Message  string    `json:"message"`
	Mentions []Mention `json:"mentions,omitempty"`
}

// Validate checks the rules the schema cannot express.
//
// Everything rejected here becomes a malformed result: the text is stored, the
// turn is completed_with_warning, and no downstream job is created. That
// is the right home for the duplicate-role rule in particular. policy also
// rejects a duplicate target, but it does so as a caller error that fails the
// whole operation — which for an agent turn would mean losing the turn's output
// entirely over a mistake the design already says how to handle.
func (f FinalOutput) Validate() error {
	if strings.TrimSpace(f.Message) == "" {
		return fmt.Errorf("%w: \"message\" must not be empty", ErrInvalidResult)
	}
	seen := make(map[model.Name]bool, len(f.Mentions))
	for i, m := range f.Mentions {
		if _, err := model.ParseName("mention role", m.Role.String()); err != nil {
			return fmt.Errorf("%w: mentions[%d]: %w", ErrInvalidResult, i, err)
		}
		if seen[m.Role] {
			return fmt.Errorf("%w: mentions[%d]: role %q is named more than once",
				ErrInvalidResult, i, m.Role)
		}
		seen[m.Role] = true
		if strings.TrimSpace(m.Task) == "" {
			return fmt.Errorf("%w: mentions[%d]: \"task\" must not be empty", ErrInvalidResult, i)
		}
		if m.Priority != "" {
			if _, err := model.ParsePriority(m.Priority.String()); err != nil {
				return fmt.Errorf("%w: mentions[%d]: %w", ErrInvalidResult, i, err)
			}
		}
	}
	return nil
}

// ParseFinalOutput decodes and validates one structured result.
//
// Decoding is strict: unknown fields are refused and trailing content after the
// object is refused. A provider that emitted a second JSON document, or wrapped
// the result in a field we do not know, has not satisfied the schema, and the
// safe reading of "not satisfied" is malformed — the design keeps the text and
// refuses to route on it.
func ParseFinalOutput(raw []byte) (FinalOutput, error) {
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.DisallowUnknownFields()
	var out FinalOutput
	if err := dec.Decode(&out); err != nil {
		return FinalOutput{}, fmt.Errorf("%w: %w", ErrInvalidResult, err)
	}
	if dec.More() {
		return FinalOutput{}, fmt.Errorf("%w: trailing content after the result object", ErrInvalidResult)
	}
	if err := out.Validate(); err != nil {
		return FinalOutput{}, err
	}
	return out, nil
}

// InterpretOutput turns one provider final payload into the three fields a
// TurnResult carries: the parsed result, the text to store, and the reason the
// two disagree.
//
// This is the design's whole decision in one place, and it is shared rather than
// per-adapter so that "useful text that violates the schema" means the same
// thing for Claude and for Codex. The returned text is what the channel will
// show: a valid result shows its message, and an invalid one shows exactly what
// the provider produced, because Veil has nothing better to offer and must not
// invent a summary.
//
// A caller that has already stripped the payload to nothing gets an empty
// result with a stated reason rather than a silent success, so the turn cannot
// complete claiming output it does not have.
func InterpretOutput(raw string) (final *FinalOutput, text, malformedReason string) {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return nil, "", "the provider produced no final output"
	}
	parsed, err := ParseFinalOutput([]byte(trimmed))
	if err != nil {
		// The raw payload is what gets stored, not the trimmed one: the design says
		// the text is preserved, and trimming is a parsing convenience.
		return nil, raw, fmt.Sprintf("the final result did not satisfy the output schema: %v", err)
	}
	return &parsed, parsed.Message, ""
}

// CheckOutputSize enforces the Veil-side output bound of one turn.
//
// Exceeding it is a failure rather than a truncation. Truncating a structured
// result would produce a syntactically broken document that InterpretOutput
// would then class as malformed — reporting a schema violation for what is
// really a size limit, and hiding the limit from the operator who has to raise
// it.
func CheckOutputSize(raw string, limit int) error {
	if limit <= 0 || len(raw) <= limit {
		return nil
	}
	return fmt.Errorf("%w: final output is %d bytes, over the %d-byte limit",
		ErrInvalidResult, len(raw), limit)
}
