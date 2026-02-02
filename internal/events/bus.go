package events

import (
	"sync"
	"time"
)

type EventType string

const (
	EventStarted EventType = "started"
	EventStdout  EventType = "stdout"
	EventStderr  EventType = "stderr"
	EventExited  EventType = "exited"
	EventError   EventType = "error"
)

type ScriptEvent struct {
	JobID string
	Type  EventType
	Time  time.Time

	// For stdout/stderr/error:
	Text string

	// For exit:
	ExitCode *int
}

type Bus struct {
	mu   sync.RWMutex
	subs map[int]chan ScriptEvent
	next int
}

func NewBus() *Bus {
	return &Bus{subs: make(map[int]chan ScriptEvent)}
}

// Subscribe returns a read-only channel and an unsubscribe function.
// buffer controls how many events can queue per subscriber.
func (b *Bus) Subscribe(buffer int) (<-chan ScriptEvent, func()) {
	if buffer <= 0 {
		buffer = 128
	}

	b.mu.Lock()
	id := b.next
	b.next++
	ch := make(chan ScriptEvent, buffer)
	b.subs[id] = ch
	b.mu.Unlock()

	unsub := func() {
		b.mu.Lock()
		if c, ok := b.subs[id]; ok {
			delete(b.subs, id)
			close(c)
		}
		b.mu.Unlock()
	}

	return ch, unsub
}

func (b *Bus) Publish(e ScriptEvent) {
	b.mu.RLock()
	defer b.mu.RUnlock()

	for _, ch := range b.subs {
		// Don't let slow subscribers block the runner.
		select {
		case ch <- e:
		default:
			// drop for this subscriber
		}
	}
}
