package raft

import (
	"context"
	"sync"
	"sync/atomic"
	"time"
)

type requestIDKey struct{}

// WithRequestID attaches an advisory request trace identifier to ctx.
// It does not alter consensus semantics or persisted log payloads.
func WithRequestID(ctx context.Context, id string) context.Context {
	if id == "" {
		return ctx
	}
	return context.WithValue(ctx, requestIDKey{}, id)
}

// RequestIDFromContext returns the request trace identifier from ctx, if any.
func RequestIDFromContext(ctx context.Context) string {
	if ctx == nil {
		return ""
	}
	id, _ := ctx.Value(requestIDKey{}).(string)
	return id
}

// Event captures a real Raft, WAL, RPC, or lifecycle occurrence without
// including client key/value payloads.
type Event struct {
	ID         uint64         `json:"id"`
	Timestamp  time.Time      `json:"timestamp"`
	NodeID     string         `json:"node_id"`
	Type       string         `json:"type"`
	Category   string         `json:"category"`
	Term       uint64         `json:"term"`
	Role       Role           `json:"role"`
	LeaderID   string         `json:"leader_id,omitempty"`
	Commit     uint64         `json:"commit_index"`
	Applied    uint64         `json:"applied_index"`
	LastIndex  uint64         `json:"last_index"`
	PeerID     string         `json:"peer_id,omitempty"`
	RequestID  string         `json:"request_id,omitempty"`
	DurationNs int64          `json:"duration_ns,omitempty"`
	Error      string         `json:"error,omitempty"`
	Attributes map[string]any `json:"attributes,omitempty"`
}

// EventSink receives structured events without blocking consensus callers.
type EventSink interface {
	Emit(Event)
}

// EventBusStats summarizes ring-buffer occupancy and drop/eviction counters.
type EventBusStats struct {
	Capacity          int    `json:"capacity"`
	Buffered          int    `json:"buffered"`
	OldestID          uint64 `json:"oldest_id"`
	NewestID          uint64 `json:"newest_id"`
	Emitted           uint64 `json:"emitted_total"`
	IngestDropped     uint64 `json:"ingest_dropped_total"`
	RingEvicted       uint64 `json:"ring_evicted_total"`
	SubscriberDropped uint64 `json:"subscriber_dropped_total"`
	Subscribers       int    `json:"subscribers"`
}

type eventSubscriber struct {
	id      uint64
	mu      sync.Mutex
	closed  bool
	ch      chan Event
	dropped atomic.Uint64
}

func (s *eventSubscriber) close() {
	s.mu.Lock()
	if !s.closed {
		s.closed = true
		close(s.ch)
	}
	s.mu.Unlock()
}

// EventSubscription represents an active live stream consumer.
type EventSubscription struct {
	Events  <-chan Event
	Dropped *atomic.Uint64
	Cancel  func()
}

// EventBus is a non-blocking, bounded ring-buffered event dispatcher with
// monotonic IDs, replay support, and explicit drop accounting.
type EventBus struct {
	capacity int
	ingest   chan Event
	flushCh  chan chan struct{}
	stopCh   chan struct{}
	doneCh   chan struct{}
	closed   atomic.Bool
	stopOnce sync.Once

	ingestDropped     atomic.Uint64
	subscriberDropped atomic.Uint64

	mu      sync.RWMutex
	ring    []Event
	head    int
	count   int
	nextID  uint64
	emitted uint64
	evicted uint64
	subs    map[uint64]*eventSubscriber
	nextSub uint64
}

// NewEventBus starts a bounded EventBus. Capacity defaults to 4096 if <= 0.
func NewEventBus(capacity int) *EventBus {
	if capacity <= 0 {
		capacity = 4096
	}
	ingestCap := capacity
	if ingestCap < 256 {
		ingestCap = 256
	}
	b := &EventBus{
		capacity: capacity,
		ingest:   make(chan Event, ingestCap),
		flushCh:  make(chan chan struct{}),
		stopCh:   make(chan struct{}),
		doneCh:   make(chan struct{}),
		ring:     make([]Event, capacity),
		subs:     make(map[uint64]*eventSubscriber),
	}
	go b.loop()
	return b
}

// Emit enqueues an event without blocking. If the ingest queue is full, the
// event is accounted for in ingest_dropped_total and never stalls the caller.
func (b *EventBus) Emit(ev Event) {
	if b == nil || b.closed.Load() {
		return
	}
	if ev.Timestamp.IsZero() {
		ev.Timestamp = time.Now().UTC()
	}
	select {
	case b.ingest <- ev:
	default:
		b.ingestDropped.Add(1)
	}
}

func (b *EventBus) loop() {
	defer close(b.doneCh)
	for {
		select {
		case ev := <-b.ingest:
			b.publish(ev)
		case ack := <-b.flushCh:
			for {
				select {
				case ev := <-b.ingest:
					b.publish(ev)
				default:
					close(ack)
					goto next
				}
			}
		case <-b.stopCh:
			for {
				select {
				case ev := <-b.ingest:
					b.publish(ev)
				default:
					b.closeSubscribers()
					return
				}
			}
		}
	next:
	}
}

func (b *EventBus) publish(ev Event) {
	b.mu.Lock()
	b.nextID++
	ev.ID = b.nextID
	b.emitted++
	if b.count == b.capacity {
		b.ring[b.head] = ev
		b.head = (b.head + 1) % b.capacity
		b.evicted++
	} else {
		idx := (b.head + b.count) % b.capacity
		b.ring[idx] = ev
		b.count++
	}
	subs := make([]*eventSubscriber, 0, len(b.subs))
	for _, sub := range b.subs {
		subs = append(subs, sub)
	}
	b.mu.Unlock()

	for _, sub := range subs {
		sub.mu.Lock()
		if !sub.closed {
			select {
			case sub.ch <- ev:
			default:
				sub.dropped.Add(1)
				b.subscriberDropped.Add(1)
			}
		}
		sub.mu.Unlock()
	}
}

func (b *EventBus) closeSubscribers() {
	b.mu.Lock()
	subs := make([]*eventSubscriber, 0, len(b.subs))
	for id, sub := range b.subs {
		subs = append(subs, sub)
		delete(b.subs, id)
	}
	b.mu.Unlock()
	for _, sub := range subs {
		sub.close()
	}
}

// Flush waits until all previously emitted events have been assigned IDs and
// inserted into the ring buffer. Intended for deterministic tests.
func (b *EventBus) Flush(ctx context.Context) error {
	if b == nil || b.closed.Load() {
		return nil
	}
	ack := make(chan struct{})
	select {
	case b.flushCh <- ack:
	case <-b.doneCh:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
	select {
	case <-ack:
		return nil
	case <-b.doneCh:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// Close drains queued events and stops the dispatcher goroutine.
func (b *EventBus) Close() {
	if b == nil {
		return
	}
	b.stopOnce.Do(func() {
		b.closed.Store(true)
		close(b.stopCh)
	})
	<-b.doneCh
}

func (b *EventBus) snapshotLocked(sinceID uint64, limit int) (events []Event, gap bool, evictedBefore uint64, stats EventBusStats) {
	stats = b.statsLocked()
	oldest := stats.OldestID
	if sinceID > 0 && oldest > 0 && sinceID+1 < oldest {
		gap = true
		evictedBefore = oldest - 1 - sinceID
	}
	events = make([]Event, 0, b.count)
	for i := 0; i < b.count; i++ {
		ev := b.ring[(b.head+i)%b.capacity]
		if ev.ID > sinceID {
			events = append(events, ev)
		}
	}
	if limit > 0 && len(events) > limit {
		events = events[len(events)-limit:]
	}
	return events, gap, evictedBefore, stats
}

func (b *EventBus) statsLocked() EventBusStats {
	var oldest, newest uint64
	if b.count > 0 {
		oldest = b.ring[b.head].ID
		newest = b.ring[(b.head+b.count-1)%b.capacity].ID
	}
	return EventBusStats{
		Capacity:          b.capacity,
		Buffered:          b.count,
		OldestID:          oldest,
		NewestID:          newest,
		Emitted:           b.emitted,
		IngestDropped:     b.ingestDropped.Load(),
		RingEvicted:       b.evicted,
		SubscriberDropped: b.subscriberDropped.Load(),
		Subscribers:       len(b.subs),
	}

}

// History returns buffered events with ID > sinceID (bounded to last limit if > 0).
func (b *EventBus) History(sinceID uint64, limit int) ([]Event, EventBusStats) {
	b.mu.RLock()
	defer b.mu.RUnlock()
	events, _, _, stats := b.snapshotLocked(sinceID, limit)
	return events, stats
}

// Stats returns current EventBus buffer and loss counters.
func (b *EventBus) Stats() EventBusStats {
	b.mu.RLock()
	defer b.mu.RUnlock()
	return b.statsLocked()
}

// Subscribe atomically snapshots missed events with ID > lastEventID and
// registers a non-blocking live channel.
func (b *EventBus) Subscribe(lastEventID uint64, bufSize int) (replay []Event, gap bool, evictedBefore uint64, sub EventSubscription) {
	if bufSize <= 0 {
		bufSize = 256
	}
	b.mu.Lock()
	replay, gap, evictedBefore, _ = b.snapshotLocked(lastEventID, 0)
	if b.closed.Load() {
		b.mu.Unlock()
		ch := make(chan Event)
		close(ch)
		return replay, gap, evictedBefore, EventSubscription{
			Events:  ch,
			Dropped: &atomic.Uint64{},
			Cancel:  func() {},
		}
	}
	b.nextSub++
	id := b.nextSub
	s := &eventSubscriber{id: id, ch: make(chan Event, bufSize)}
	b.subs[id] = s
	b.mu.Unlock()

	var cancelOnce sync.Once
	return replay, gap, evictedBefore, EventSubscription{
		Events:  s.ch,
		Dropped: &s.dropped,
		Cancel: func() {
			cancelOnce.Do(func() {
				b.mu.Lock()
				cur, ok := b.subs[id]
				if ok {
					delete(b.subs, id)
				}
				b.mu.Unlock()
				if ok {
					cur.close()
				}
			})
		},
	}
}
