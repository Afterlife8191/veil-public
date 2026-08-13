package model

import (
	"errors"
	"io"
	"strings"
	"sync"
	"testing"
	"time"
)

func TestNewIDFormat(t *testing.T) {
	for i := 0; i < 256; i++ {
		id := NewID()
		if _, err := ParseID(string(id)); err != nil {
			t.Fatalf("generated id %q failed its own parser: %v", id, err)
		}
		if got := len(id); got != idLen {
			t.Fatalf("id %q length = %d, want %d", id, got, idLen)
		}
		if id[14] != '7' {
			t.Fatalf("id %q version nibble = %q, want '7'", id, id[14])
		}
		switch id[19] {
		case '8', '9', 'a', 'b':
		default:
			t.Fatalf("id %q variant nibble = %q, want 8/9/a/b", id, id[19])
		}
		if strings.ToLower(string(id)) != string(id) {
			t.Fatalf("id %q is not lowercase", id)
		}
	}
}

// TestNewIDMonotonic is the property the store depends on: IDs are primary
// keys and keyset pagination reads them in order, so two IDs minted back to
// back must never sort equal or backwards.
func TestNewIDMonotonic(t *testing.T) {
	const n = 20000
	prev := NewID()
	for i := 1; i < n; i++ {
		next := NewID()
		if string(next) <= string(prev) {
			t.Fatalf("id %d: %q does not sort after %q", i, next, prev)
		}
		prev = next
	}
}

// TestNewIDMonotonicConcurrent proves the generator is safe under the
// concurrent transactions the store runs. Run with -race.
func TestNewIDMonotonicConcurrent(t *testing.T) {
	const (
		workers   = 8
		perWorker = 500
	)
	var (
		wg  sync.WaitGroup
		mu  sync.Mutex
		all = make([]ID, 0, workers*perWorker)
	)
	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			local := make([]ID, 0, perWorker)
			for i := 0; i < perWorker; i++ {
				local = append(local, NewID())
			}
			mu.Lock()
			all = append(all, local...)
			mu.Unlock()
		}()
	}
	wg.Wait()

	seen := make(map[ID]bool, len(all))
	for _, id := range all {
		if seen[id] {
			t.Fatalf("duplicate id %q under concurrency", id)
		}
		seen[id] = true
	}
	if len(seen) != workers*perWorker {
		t.Fatalf("got %d unique ids, want %d", len(seen), workers*perWorker)
	}
}

// TestGeneratorCounterWithinMillisecond pins the RFC 9562 method-3 behavior:
// several IDs minted inside one frozen millisecond must still increase, which
// they can only do through the rand_a counter.
func TestGeneratorCounterWithinMillisecond(t *testing.T) {
	frozen := time.UnixMilli(1_760_000_000_000)
	g := newTestGenerator(func() time.Time { return frozen }, zeroReader{})

	prev, err := g.NewID()
	if err != nil {
		t.Fatalf("NewID: %v", err)
	}
	for i := 1; i < 64; i++ {
		next, err := g.NewID()
		if err != nil {
			t.Fatalf("NewID %d: %v", i, err)
		}
		if string(next) <= string(prev) {
			t.Fatalf("frozen-clock id %d: %q does not sort after %q", i, next, prev)
		}
		// The timestamp field must be identical; only the counter moved.
		if next[:13] != prev[:13] {
			t.Fatalf("timestamp field changed under a frozen clock: %q vs %q", next[:13], prev[:13])
		}
		prev = next
	}
}

// TestGeneratorClockGoesBackwards covers an NTP step or suspend/resume. The
// generator must not emit an ID that sorts before one it already handed out,
// because that ID may already be a primary key.
func TestGeneratorClockGoesBackwards(t *testing.T) {
	var mu sync.Mutex
	// First call sees a late time, subsequent calls see an earlier one and
	// then recover past it.
	times := []time.Time{
		time.UnixMilli(1_760_000_000_100),
		time.UnixMilli(1_760_000_000_050), // step backwards
		time.UnixMilli(1_760_000_000_050),
		time.UnixMilli(1_760_000_000_200), // clock catches up
	}
	i := 0
	now := func() time.Time {
		mu.Lock()
		defer mu.Unlock()
		t := times[min(i, len(times)-1)]
		i++
		return t
	}
	g := newTestGenerator(now, zeroReader{})

	first, err := g.NewID()
	if err != nil {
		t.Fatalf("NewID: %v", err)
	}
	second, err := g.NewID()
	if err != nil {
		t.Fatalf("NewID: %v", err)
	}
	if string(second) <= string(first) {
		t.Fatalf("backwards clock produced non-increasing ids: %q then %q", first, second)
	}
}

func TestGeneratorEntropyFailure(t *testing.T) {
	g := newTestGenerator(time.Now, failingReader{})
	if _, err := g.NewID(); err == nil {
		t.Fatal("want an error when the entropy source fails, got nil")
	}
}

func TestParseIDRejects(t *testing.T) {
	valid := string(NewID())

	tests := []struct {
		name string
		in   string
	}{
		{"empty", ""},
		{"too short", valid[:35]},
		{"too long", valid + "0"},
		{"uppercase hex", strings.ToUpper(valid)},
		{"missing hyphen", strings.Replace(valid, "-", "0", 1)},
		{"hyphen in wrong place", "0199f94c-ae53e-70e3-9fe4-3e90b0ce068"},
		{"non-hex byte", "z199f94c-e53e-70e3-9fe4-3e90b0ce0685"},
		{"version 4 not 7", "0199f94c-e53e-40e3-9fe4-3e90b0ce0685"},
		{"version 1 not 7", "0199f94c-e53e-10e3-9fe4-3e90b0ce0685"},
		{"bad variant c", "0199f94c-e53e-70e3-cfe4-3e90b0ce0685"},
		{"bad variant 7", "0199f94c-e53e-70e3-7fe4-3e90b0ce0685"},
		{"braced form", "{" + valid + "}"},
		{"urn form", "urn:uuid:" + valid},
		// A trailing newline must not be accepted: an ID that survives
		// validation reaches audit rendering and error messages.
		{"trailing newline", valid + "\n"},
		{"embedded newline", valid[:18] + "\n" + valid[19:]},
		{"embedded null", valid[:18] + "\x00" + valid[19:]},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := ParseID(tc.in); err == nil {
				t.Fatalf("ParseID(%q) = nil error, want rejection", tc.in)
			} else if !errors.Is(err, ErrInvalidID) {
				t.Fatalf("ParseID(%q) error = %v, want ErrInvalidID", tc.in, err)
			}
			if ID(tc.in).Valid() {
				t.Fatalf("ID(%q).Valid() = true, want false", tc.in)
			}
		})
	}
}

func TestIDTime(t *testing.T) {
	want := time.UnixMilli(1_760_000_000_123)
	g := newTestGenerator(func() time.Time { return want }, zeroReader{})
	id, err := g.NewID()
	if err != nil {
		t.Fatalf("NewID: %v", err)
	}
	got, err := id.Time()
	if err != nil {
		t.Fatalf("Time: %v", err)
	}
	if !got.Equal(want) {
		t.Fatalf("Time() = %v, want %v", got, want)
	}
}

func TestIDTimeRejectsInvalid(t *testing.T) {
	if _, err := ID("not-a-uuid").Time(); err == nil {
		t.Fatal("want an error for an invalid id, got nil")
	}
}

type zeroReader struct{}

func (zeroReader) Read(p []byte) (int, error) {
	for i := range p {
		p[i] = 0
	}
	return len(p), nil
}

type failingReader struct{}

func (failingReader) Read([]byte) (int, error) { return 0, io.ErrUnexpectedEOF }

// TestGeneratorSurvivesSustainedClockRollback covers a large backwards NTP
// step. The generator must keep minting strictly increasing IDs immediately:
// waiting for wall time to catch up would stall every insert for the whole
// duration of the correction, which can be minutes or hours.
func TestGeneratorSurvivesSustainedClockRollback(t *testing.T) {
	const (
		start   = 1_760_000_000_000
		rolled  = start - 3_600_000 // one hour backwards
		perStep = 10_000            // more than the 4096 sub-millisecond counter
	)
	var mu sync.Mutex
	calls := 0
	now := func() time.Time {
		mu.Lock()
		defer mu.Unlock()
		calls++
		if calls == 1 {
			return time.UnixMilli(start)
		}
		// The clock stays an hour behind for the rest of the run.
		return time.UnixMilli(rolled)
	}
	g := newTestGenerator(now, zeroReader{})

	prev, err := g.NewID()
	if err != nil {
		t.Fatalf("NewID: %v", err)
	}
	for i := 1; i < perStep; i++ {
		next, err := g.NewID()
		if err != nil {
			t.Fatalf("NewID %d: %v", i, err)
		}
		if string(next) <= string(prev) {
			t.Fatalf("id %d: %q does not sort after %q under a rolled-back clock", i, next, prev)
		}
		prev = next
	}

	// The logical clock ran ahead of wall time by one millisecond per 4096
	// IDs, not by the hour the clock jumped: the lead stays proportional to
	// the IDs actually minted.
	ts, err := prev.Time()
	if err != nil {
		t.Fatal(err)
	}
	if lead := ts.UnixMilli() - start; lead < 0 || lead > perStep/counterMax+2 {
		t.Fatalf("logical clock ran %d ms ahead of the last good wall time, want a small bounded lead", lead)
	}
}
