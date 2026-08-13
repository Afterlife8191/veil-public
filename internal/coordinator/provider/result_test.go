package provider

import (
	"encoding/json"
	"strings"
	"testing"

	"github.com/Afterlife8191/veil-public/internal/coordinator/model"
)

func TestParseFinalOutput(t *testing.T) {
	cases := []struct {
		name    string
		raw     string
		wantErr string
		want    FinalOutput
	}{
		{
			name: "the design's own example",
			raw: `{"message":"Implementation complete. Tests pass.",
			       "mentions":[{"role":"reviewer","task":"Review the implementation.","priority":"normal"}]}`,
			want: FinalOutput{
				Message: "Implementation complete. Tests pass.",
				Mentions: []Mention{
					{Role: "reviewer", Task: "Review the implementation.", Priority: model.PriorityNormal},
				},
			},
		},
		{
			name: "message only",
			raw:  `{"message":"done"}`,
			want: FinalOutput{Message: "done"},
		},
		{
			name: "priority may be omitted",
			raw:  `{"message":"done","mentions":[{"role":"builder","task":"build it"}]}`,
			want: FinalOutput{
				Message:  "done",
				Mentions: []Mention{{Role: "builder", Task: "build it"}},
			},
		},
		{
			name: "agent urgent request is preserved for the clamp to record",
			raw:  `{"message":"done","mentions":[{"role":"builder","task":"build it","priority":"urgent"}]}`,
			want: FinalOutput{
				Message:  "done",
				Mentions: []Mention{{Role: "builder", Task: "build it", Priority: model.PriorityUrgent}},
			},
		},
		{name: "not json", raw: `hello there`, wantErr: "invalid provider result"},
		{name: "empty message", raw: `{"message":""}`, wantErr: `"message" must not be empty`},
		{name: "whitespace message", raw: `{"message":"   \n"}`, wantErr: `"message" must not be empty`},
		{name: "missing message", raw: `{"mentions":[]}`, wantErr: `"message" must not be empty`},
		{
			name:    "unknown field",
			raw:     `{"message":"done","dispatch":"now"}`,
			wantErr: "unknown field",
		},
		{
			name:    "unknown mention field",
			raw:     `{"message":"done","mentions":[{"role":"a","task":"t","channel":"other"}]}`,
			wantErr: "unknown field",
		},
		{
			name:    "trailing document",
			raw:     `{"message":"done"} {"message":"also done"}`,
			wantErr: "trailing content",
		},
		{
			name:    "duplicate role",
			raw:     `{"message":"done","mentions":[{"role":"a","task":"x"},{"role":"a","task":"y"}]}`,
			wantErr: "named more than once",
		},
		{
			name:    "role that is not a valid identifier",
			raw:     `{"message":"done","mentions":[{"role":"../etc","task":"x"}]}`,
			wantErr: "mention role",
		},
		{
			name:    "empty task",
			raw:     `{"message":"done","mentions":[{"role":"a","task":"  "}]}`,
			wantErr: `"task" must not be empty`,
		},
		{
			name:    "priority outside the enum",
			raw:     `{"message":"done","mentions":[{"role":"a","task":"x","priority":"critical"}]}`,
			wantErr: "priority",
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got, err := ParseFinalOutput([]byte(tc.raw))
			if tc.wantErr != "" {
				if err == nil {
					t.Fatalf("want error containing %q, got %+v", tc.wantErr, got)
				}
				if !strings.Contains(err.Error(), tc.wantErr) {
					t.Fatalf("error %q does not contain %q", err, tc.wantErr)
				}
				return
			}
			if err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
			if got.Message != tc.want.Message || len(got.Mentions) != len(tc.want.Mentions) {
				t.Fatalf("got %+v, want %+v", got, tc.want)
			}
			for i := range got.Mentions {
				if got.Mentions[i] != tc.want.Mentions[i] {
					t.Fatalf("mention %d = %+v, want %+v", i, got.Mentions[i], tc.want.Mentions[i])
				}
			}
		})
	}
}

func TestInterpretOutput(t *testing.T) {
	cases := []struct {
		name          string
		raw           string
		wantFinal     bool
		wantText      string
		wantMalformed string
	}{
		{
			name:      "valid result shows its message",
			raw:       `{"message":"all green"}`,
			wantFinal: true,
			wantText:  "all green",
		},
		{
			name:          "no output at all",
			raw:           "   \n\t ",
			wantText:      "",
			wantMalformed: "produced no final output",
		},
		{
			// the design: useful text that violates the schema is stored verbatim and
			// creates no downstream job.
			name:          "useful prose is kept verbatim",
			raw:           "  I finished the refactor but forgot the schema.  ",
			wantText:      "  I finished the refactor but forgot the schema.  ",
			wantMalformed: "did not satisfy the output schema",
		},
		{
			name:          "structurally valid json that breaks the contract",
			raw:           `{"message":"done","mentions":[{"role":"a","task":"x"},{"role":"a","task":"y"}]}`,
			wantText:      `{"message":"done","mentions":[{"role":"a","task":"x"},{"role":"a","task":"y"}]}`,
			wantMalformed: "did not satisfy the output schema",
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			final, text, malformed := InterpretOutput(tc.raw)
			if tc.wantFinal != (final != nil) {
				t.Fatalf("final = %v, want present=%v", final, tc.wantFinal)
			}
			if text != tc.wantText {
				t.Fatalf("text = %q, want %q", text, tc.wantText)
			}
			switch {
			case tc.wantMalformed == "" && malformed != "":
				t.Fatalf("unexpected malformed reason %q", malformed)
			case tc.wantMalformed != "" && !strings.Contains(malformed, tc.wantMalformed):
				t.Fatalf("malformed reason %q does not contain %q", malformed, tc.wantMalformed)
			}
		})
	}
}

// A malformed result must never turn into an executable mention. This
// asserts the property directly rather than through one example: whenever
// InterpretOutput reports a malformed reason, there is no parsed output for a
// caller to route on.
func TestMalformedOutputNeverRoutes(t *testing.T) {
	for _, raw := range []string{
		``,
		`{`,
		`{"message":""}`,
		`{"message":"x","mentions":[{"role":"A","task":"x"}]}`,
		`{"message":"x","mentions":[{"role":"a","task":"x","priority":"asap"}]}`,
		`{"message":"x"}{"message":"y"}`,
		`{"message":"x","extra":1}`,
	} {
		final, _, malformed := InterpretOutput(raw)
		if malformed == "" {
			t.Fatalf("input %q was accepted; expected it to be malformed", raw)
		}
		if final != nil {
			t.Fatalf("input %q reported malformed and still produced a routable result", raw)
		}
	}
}

func TestCheckOutputSize(t *testing.T) {
	if err := CheckOutputSize("0123456789", 0); err != nil {
		t.Fatalf("an unset limit must not bound output: %v", err)
	}
	if err := CheckOutputSize("0123456789", 10); err != nil {
		t.Fatalf("output at the limit must pass: %v", err)
	}
	err := CheckOutputSize("0123456789x", 10)
	if err == nil {
		t.Fatal("output over the limit must fail rather than truncate")
	}
	if !strings.Contains(err.Error(), "over the 10-byte limit") {
		t.Fatalf("error %q should name the limit", err)
	}
}

// The schema shipped to providers and the parser used on their answers must
// agree. Encoding a value the parser accepts and decoding it back is the
// cheapest check that the struct tags did not drift from the schema text.
func TestFinalOutputRoundTrip(t *testing.T) {
	want := FinalOutput{
		Message:  "done",
		Mentions: []Mention{{Role: "reviewer", Task: "review", Priority: model.PriorityNormal}},
	}
	raw, err := json.Marshal(want)
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}
	got, err := ParseFinalOutput(raw)
	if err != nil {
		t.Fatalf("the parser rejected its own encoding %s: %v", raw, err)
	}
	if got.Message != want.Message || len(got.Mentions) != 1 || got.Mentions[0] != want.Mentions[0] {
		t.Fatalf("round trip changed the value: %+v", got)
	}
}

// The schema text must itself be valid JSON — it is handed to a provider CLI,
// where a syntax error would surface as an unexplained refusal to start.
func TestFinalOutputSchemaIsValidJSON(t *testing.T) {
	var doc map[string]any
	if err := json.Unmarshal([]byte(FinalOutputSchema), &doc); err != nil {
		t.Fatalf("FinalOutputSchema is not valid JSON: %v", err)
	}
	if doc["additionalProperties"] != false {
		t.Fatal("the schema must refuse unknown fields, matching ParseFinalOutput")
	}
}
