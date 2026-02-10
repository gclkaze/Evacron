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

	Text     string
	ExitCode *int
}

type Bus struct {
	mu sync.RWMutex

	// jobID -> subID -> channel
	subsByJob map[string]map[int]chan ScriptEvent

	// optional: subscribers for all jobs
	subsAll map[int]chan ScriptEvent

	next int
}

func NewBus() *Bus {
	return &Bus{
		subsByJob: make(map[string]map[int]chan ScriptEvent),
		subsAll:   make(map[int]chan ScriptEvent),
	}
}

func (b *Bus) Subscribe(jobID string, buffer int) (<-chan ScriptEvent, func()) {
	if buffer <= 0 {
		buffer = 128
	}

	b.mu.Lock()
	id := b.next
	b.next++

	ch := make(chan ScriptEvent, buffer)

	if _, ok := b.subsByJob[jobID]; !ok {
		b.subsByJob[jobID] = make(map[int]chan ScriptEvent)
	}
	b.subsByJob[jobID][id] = ch
	b.mu.Unlock()

	unsub := func() {
		b.mu.Lock()
		if m, ok := b.subsByJob[jobID]; ok {
			if c, ok := m[id]; ok {
				delete(m, id)
				close(c)
			}
			if len(m) == 0 {
				delete(b.subsByJob, jobID) // cleanup
			}
		}
		b.mu.Unlock()
	}

	return ch, unsub
}

// SubscribeAll is useful for logs/telemetry or a UI showing all jobs.
func (b *Bus) SubscribeAll(buffer int) (<-chan ScriptEvent, func()) {
	if buffer <= 0 {
		buffer = 128
	}

	b.mu.Lock()
	id := b.next
	b.next++

	ch := make(chan ScriptEvent, buffer)
	b.subsAll[id] = ch
	b.mu.Unlock()

	unsub := func() {
		b.mu.Lock()
		if c, ok := b.subsAll[id]; ok {
			delete(b.subsAll, id)
			close(c)
		}
		b.mu.Unlock()
	}

	return ch, unsub
}

func (b *Bus) Publish(e ScriptEvent) {
	b.mu.RLock()
	defer b.mu.RUnlock()

	// Send to job-specific subscribers
	if m, ok := b.subsByJob[e.JobID]; ok {
		for _, ch := range m {
			select {
			case ch <- e:
			default:
				// drop for this subscriber
			}
		}
	}

	// Send to global subscribers
	for _, ch := range b.subsAll {
		select {
		case ch <- e:
		default:
		}
	}
}
