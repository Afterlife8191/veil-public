package service

import (
	"sync"

	"github.com/Afterlife8191/veil-public/internal/coordinator/model"
)

// broker wakes event-stream watchers when a channel may have new events.
//
// It carries no payload, and that is the design rather than an omission.
//
// A broker that delivered events would become a second source of truth beside
// the database, and the two would disagree in exactly the cases that matter: a
// subscriber that is slow, a subscriber that connects mid-transaction, an
// event published before its transaction committed, or a buffer that overflows
// and silently drops a record. the plan requires streaming
// "without dropping retained events silently", and the cheapest way to make a
// drop impossible is to have nothing to drop — every watcher re-reads the
// store from its own durable cursor, and a signal only tells it when to look.
//
// The cost is one query per wake-up. The benefit is that a lost, duplicated,
// or coalesced signal cannot lose an event: the worst outcome is that a
// watcher notices late, and the periodic re-read in the stream handler bounds
// even that.
type broker struct {
	mu   sync.Mutex
	next uint64
	subs map[model.ID]map[uint64]chan struct{}
}

func newBroker() *broker {
	return &broker{subs: make(map[model.ID]map[uint64]chan struct{})}
}

// subscribe registers a watcher for a channel and returns its wake-up channel.
//
// The channel has capacity 1 and is written non-blockingly, so signals
// coalesce: a watcher that is busy reading sees one pending wake-up no matter
// how many writes arrived while it was away, and a fast writer can never grow
// a slow watcher's memory. Coalescing is safe precisely because the signal is
// not the data.
func (b *broker) subscribe(channelID model.ID) (<-chan struct{}, func()) {
	ch := make(chan struct{}, 1)

	b.mu.Lock()
	b.next++
	id := b.next
	if b.subs[channelID] == nil {
		b.subs[channelID] = make(map[uint64]chan struct{})
	}
	b.subs[channelID][id] = ch
	b.mu.Unlock()

	return ch, func() {
		b.mu.Lock()
		defer b.mu.Unlock()
		if m := b.subs[channelID]; m != nil {
			delete(m, id)
			if len(m) == 0 {
				delete(b.subs, channelID)
			}
		}
	}
}

// notify wakes every watcher of a channel.
func (b *broker) notify(channelID model.ID) {
	b.mu.Lock()
	defer b.mu.Unlock()
	for _, ch := range b.subs[channelID] {
		select {
		case ch <- struct{}{}:
		default:
			// A wake-up is already pending; a second one would tell the
			// watcher nothing it is not about to discover.
		}
	}
}

// subscriberCount reports how many watchers a channel has, for tests and
// status output.
func (b *broker) subscriberCount(channelID model.ID) int {
	b.mu.Lock()
	defer b.mu.Unlock()
	return len(b.subs[channelID])
}
