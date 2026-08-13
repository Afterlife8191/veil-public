package httpapi

import (
	"encoding/base64"
	"encoding/json"
	"fmt"
	"strconv"

	"github.com/Afterlife8191/veil-public/internal/coordinator/model"
	"github.com/Afterlife8191/veil-public/internal/coordinator/service"
)

// cursorVersion is bumped when the encoded shape changes, so an old client's
// stored cursor is rejected with a clear error instead of being decoded into a
// position that means something else.
const cursorVersion = 1

// cursorStreamChannel names the channel event stream. Later streams (job,
// role) get their own name and decode against it.
const cursorStreamChannel = "channel"

// cursorPayload is the encoded stream position.
//
// The durable position for a channel stream is the message sequence, which
// the design makes the channel's only ordering authority: it is allocated inside the
// append transaction, so a sequence a client has seen can never be reassigned
// and a reader resuming from it cannot skip an event.
//
// The channel ID travels with it so a cursor cannot be replayed into a
// different channel. Without that, pasting one channel's cursor into another
// stream would silently start the reader at an arbitrary offset instead of
// producing an error.
type cursorPayload struct {
	V       int      `json:"v"`
	Stream  string   `json:"s"`
	Channel model.ID `json:"c"`
	Seq     int64    `json:"n"`
}

// encodeCursor renders a stream position as an opaque token.
//
// It is base64 of a compact JSON object rather than a bare sequence number
// because clients must not develop a habit of doing arithmetic on it: the design
// specifies an opaque durable cursor, and the moment a client can compute
// "cursor + 1" the encoding stops being changeable.
func encodeCursor(channelID model.ID, seq int64) string {
	b, err := json.Marshal(cursorPayload{
		V: cursorVersion, Stream: cursorStreamChannel, Channel: channelID, Seq: seq,
	})
	if err != nil {
		// The payload is three scalars and a string; marshalling cannot fail.
		// Returning an empty cursor would silently restart a reader from the
		// beginning of the channel, so make the impossible case loud.
		panic("httpapi: encode cursor: " + err.Error())
	}
	return base64.RawURLEncoding.EncodeToString(b)
}

// decodeCursor validates an opaque cursor against the stream it was presented
// to and returns the sequence to resume after.
//
// An empty cursor means "from the beginning", which is the only sensible
// reading of a client that has never connected.
func decodeCursor(raw string, channelID model.ID) (int64, error) {
	if raw == "" {
		return 0, nil
	}
	b, err := base64.RawURLEncoding.DecodeString(raw)
	if err != nil {
		return 0, fmt.Errorf("%w: cursor is not a valid stream position", service.ErrInvalidArgument)
	}
	var p cursorPayload
	if err := json.Unmarshal(b, &p); err != nil {
		return 0, fmt.Errorf("%w: cursor is not a valid stream position", service.ErrInvalidArgument)
	}
	switch {
	case p.V != cursorVersion:
		return 0, fmt.Errorf("%w: cursor was issued by an incompatible version", service.ErrInvalidArgument)
	case p.Stream != cursorStreamChannel:
		return 0, fmt.Errorf("%w: cursor belongs to a %s stream", service.ErrInvalidArgument, p.Stream)
	case p.Channel != channelID:
		return 0, fmt.Errorf("%w: cursor belongs to a different channel", service.ErrInvalidArgument)
	case p.Seq < 0:
		return 0, fmt.Errorf("%w: cursor position is negative", service.ErrInvalidArgument)
	}
	return p.Seq, nil
}

// intQuery reads a bounded non-negative integer query parameter.
func intQuery(raw string, fallback int) (int, error) {
	if raw == "" {
		return fallback, nil
	}
	v, err := strconv.Atoi(raw)
	if err != nil || v < 0 {
		return 0, fmt.Errorf("%w: %q is not a non-negative integer", service.ErrInvalidArgument, raw)
	}
	return v, nil
}
