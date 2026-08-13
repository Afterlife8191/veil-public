package model

import (
	"crypto/rand"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"sync"
	"time"
)

// ID is a UUIDv7 in canonical lowercase 8-4-4-4-12 hyphenated form.
//
// The canonical text form is stored directly as SQLite TEXT rather than a
// 16-byte BLOB. UUIDv7 puts a big-endian millisecond timestamp in the leading
// bits, so lexicographic ordering of the hex text equals creation ordering.
// That gives time-clustered index locality and stable keyset pagination while
// keeping the database inspectable during incident response. The extra 20
// bytes per ID is a deliberate trade for auditability.
//
// An ID is never a channel ordering authority. Per-channel monotonic sequence
// numbers are the only ordering authority; ID ordering is
// an index-locality property, not a guarantee callers may depend on.
type ID string

// ErrInvalidID reports a value that is not a canonical UUIDv7.
var ErrInvalidID = errors.New("invalid uuidv7")

const idLen = 36

// uuidEpochMask keeps the 48-bit millisecond timestamp field in range.
const uuidTimestampMax = 1<<48 - 1

// counterMax is the largest value of the 12-bit rand_a counter. RFC 9562
// the design method 3 reuses rand_a as a monotonic sub-millisecond counter.
const counterMax = 1<<12 - 1

// Generator mints UUIDv7 values that are strictly increasing within a single
// process, including several IDs minted inside one millisecond.
//
// Strict intra-process monotonicity matters because IDs are primary keys
// inserted under concurrent transactions: without it, two rows minted in the
// same millisecond could order arbitrarily against each other and make
// keyset pagination over ID unstable. It is not a cross-process guarantee —
// only one coordinator owns a state directory at a time,
// so a single generator covers every write path.
type Generator struct {
	mu      sync.Mutex
	lastMS  int64
	counter uint16

	// now and entropy are injectable so tests can drive clock stalls,
	// counter rollover, and entropy failure deterministically.
	now     func() time.Time
	entropy io.Reader
}

// NewGenerator returns a Generator using the wall clock and crypto/rand.
func NewGenerator() *Generator {
	return &Generator{now: time.Now, entropy: rand.Reader}
}

// newTestGenerator builds a Generator with injected time and entropy sources.
func newTestGenerator(now func() time.Time, entropy io.Reader) *Generator {
	return &Generator{now: now, entropy: entropy}
}

var defaultGenerator = NewGenerator()

// NewID returns a new UUIDv7 from the package-level generator.
//
// It panics only if the system entropy source fails. A coordinator that
// cannot generate unpredictable identifiers must not continue: degrading to
// predictable IDs would let a same-user process guess unissued job and
// message identifiers, and there is no correct partial behavior to fall back
// to at this layer.
func NewID() ID {
	id, err := defaultGenerator.NewID()
	if err != nil {
		panic(fmt.Sprintf("model: entropy source failed: %v", err))
	}
	return id
}

// NewID returns the next strictly increasing UUIDv7.
func (g *Generator) NewID() (ID, error) {
	var b [16]byte

	g.mu.Lock()
	ms, counter, err := g.nextLocked()
	if err != nil {
		g.mu.Unlock()
		return "", err
	}
	g.mu.Unlock()

	// 48-bit big-endian millisecond timestamp.
	b[0] = byte(ms >> 40)
	b[1] = byte(ms >> 32)
	b[2] = byte(ms >> 24)
	b[3] = byte(ms >> 16)
	b[4] = byte(ms >> 8)
	b[5] = byte(ms)

	// Version 7 in the high nibble of byte 6, then the 12-bit counter as
	// rand_a across the low nibble of byte 6 and all of byte 7.
	b[6] = 0x70 | byte(counter>>8&0x0f)
	b[7] = byte(counter)

	// 62 bits of randomness in rand_b, with the two variant bits forced to
	// 0b10. Entropy is drawn outside the lock: rand_b never participates in
	// the monotonicity decision, so a slow read must not serialize minting.
	if _, err := io.ReadFull(g.entropySource(), b[8:]); err != nil {
		return "", fmt.Errorf("model: read entropy: %w", err)
	}
	b[8] = 0x80 | b[8]&0x3f

	return ID(formatUUID(b)), nil
}

// nextLocked advances the timestamp/counter pair. The caller holds g.mu.
func (g *Generator) nextLocked() (ms int64, counter uint16, err error) {
	nowFn := g.now
	if nowFn == nil {
		nowFn = time.Now
	}

	ms = nowFn().UnixMilli()
	if ms < 0 || ms > uuidTimestampMax {
		return 0, 0, fmt.Errorf("model: clock outside uuidv7 range: %d", ms)
	}

	if ms > g.lastMS {
		// Fresh millisecond: restart the counter.
		g.lastMS = ms
		g.counter = 0
		return ms, 0, nil
	}

	// Wall time is at or behind the last millisecond we minted under, either
	// because several IDs are being minted inside one millisecond or because
	// the clock stepped backwards (NTP correction, suspend/resume). Both are
	// handled by a logical clock rather than by waiting: the generator keeps
	// minting under lastMS and advances lastMS itself when the sub-millisecond
	// counter runs out. Spinning until wall time catches up would stall every
	// new ID — and therefore every insert — for the whole duration of a large
	// backwards correction, which can be minutes or hours.
	if g.counter < counterMax {
		g.counter++
		return g.lastMS, g.counter, nil
	}
	// 4096 IDs inside one logical millisecond is far above any real
	// coordinator write rate, so advancing the logical millisecond is a
	// correctness backstop, not a hot path. It runs ahead of wall time by at
	// most one millisecond per 4096 IDs, and wall time reclaims the lead as
	// soon as it passes lastMS again.
	if g.lastMS >= uuidTimestampMax {
		return 0, 0, fmt.Errorf("model: logical clock outside uuidv7 range: %d", g.lastMS+1)
	}
	g.lastMS++
	g.counter = 0
	return g.lastMS, 0, nil
}

func (g *Generator) entropySource() io.Reader {
	if g.entropy == nil {
		return rand.Reader
	}
	return g.entropy
}

const hexDigits = "0123456789abcdef"

// formatUUID renders the canonical lowercase hyphenated form.
func formatUUID(b [16]byte) string {
	out := make([]byte, idLen)
	pos := 0
	for i, v := range b {
		if i == 4 || i == 6 || i == 8 || i == 10 {
			out[pos] = '-'
			pos++
		}
		out[pos] = hexDigits[v>>4]
		out[pos+1] = hexDigits[v&0x0f]
		pos += 2
	}
	return string(out)
}

// ParseID validates s as a canonical UUIDv7 and returns it.
//
// Validation is strict on purpose. Every ID in the database is minted by this
// package, so anything else arriving through the API is either a client bug
// or an attempt to forge an identifier. Accepting other UUID versions,
// uppercase hex, or brace/urn forms would let the same logical row be
// addressed by several distinct strings and defeat the uniqueness
// constraints that make idempotent replay work.
func ParseID(s string) (ID, error) {
	if len(s) != idLen {
		return "", fmt.Errorf("%w: want %d characters, got %d", ErrInvalidID, idLen, len(s))
	}
	for i := 0; i < idLen; i++ {
		c := s[i]
		if i == 8 || i == 13 || i == 18 || i == 23 {
			if c != '-' {
				return "", fmt.Errorf("%w: want '-' at offset %d", ErrInvalidID, i)
			}
			continue
		}
		if !isLowerHex(c) {
			return "", fmt.Errorf("%w: non lowercase-hex byte at offset %d", ErrInvalidID, i)
		}
	}
	// Version nibble: first character of the third group.
	if s[14] != '7' {
		return "", fmt.Errorf("%w: want version 7, got %q", ErrInvalidID, s[14])
	}
	// Variant bits: first character of the fourth group must be 8, 9, a or b
	// (binary 10xx).
	switch s[19] {
	case '8', '9', 'a', 'b':
	default:
		return "", fmt.Errorf("%w: want RFC 9562 variant, got %q", ErrInvalidID, s[19])
	}
	return ID(s), nil
}

func isLowerHex(c byte) bool {
	return (c >= '0' && c <= '9') || (c >= 'a' && c <= 'f')
}

// Valid reports whether id is a canonical UUIDv7.
func (id ID) Valid() bool {
	_, err := ParseID(string(id))
	return err == nil
}

// String returns the canonical text form.
func (id ID) String() string { return string(id) }

// Time returns the embedded millisecond timestamp.
//
// This is informational only. Timestamps never order a channel; the
// per-channel sequence does.
func (id ID) Time() (time.Time, error) {
	if _, err := ParseID(string(id)); err != nil {
		return time.Time{}, err
	}
	var raw [8]byte
	for i := 0; i < 6; i++ {
		hi := hexVal(id[timestampOffset(i)])
		lo := hexVal(id[timestampOffset(i)+1])
		raw[i+2] = hi<<4 | lo
	}
	return time.UnixMilli(int64(binary.BigEndian.Uint64(raw[:]))), nil
}

// timestampOffset maps timestamp byte index 0..5 to its offset in the
// hyphenated text form ("xxxxxxxx-xxxx-...").
func timestampOffset(i int) int {
	if i < 4 {
		return i * 2
	}
	return i*2 + 1 // past the first hyphen
}

func hexVal(c byte) byte {
	if c >= 'a' {
		return c - 'a' + 10
	}
	return c - '0'
}
