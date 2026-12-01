package forward

import (
	"sort"
	"sync"
	"time"
)

const (
	// DefaultOverlapWindow is used when a guard is configured with a
	// non-positive window. The switchover deployment always supplies its own
	// configured window; the default only keeps zero-value constructors safe.
	DefaultOverlapWindow = 10 * time.Second
	// DefaultOverlapEntries bounds the in-memory overlap memory. Entries past
	// the bound are evicted oldest-first after expired entries are swept.
	DefaultOverlapEntries = 65536
)

// Clock is the deterministic time source accepted by the overlap guard.
// *queries.ManualClock and func() time.Time both satisfy the constructor
// helpers below.
type Clock interface {
	Now() time.Time
}

// OverlapKey is the cross-ingress identity of one delivery effect: the upstream
// producer, the producer-assigned datagram ID and the receiver. Two copies of
// the same datagram share the key only when producer and ID both match;
// identical IDs from different producers use distinct keys.
type OverlapKey struct {
	Producer   string
	DatagramID string
	Receiver   string
}

// MakeOverlapKey builds an OverlapKey.
func MakeOverlapKey(producer, datagramID, receiver string) OverlapKey {
	return OverlapKey{Producer: producer, DatagramID: datagramID, Receiver: receiver}
}

// String renders the key as producer/datagram/receiver.
func (k OverlapKey) String() string {
	return k.Producer + "/" + k.DatagramID + "/" + k.Receiver
}

// OverlapDelivery is the evidence that one ingress successfully delivered a
// datagram copy to one receiver. It is the unit of cross-ingress memory.
type OverlapDelivery struct {
	Producer   string
	DatagramID string
	Receiver   string
	// Ingress is the entry point that performed the delivery.
	Ingress string
	// PlanGeneration is the plan generation the delivering ingress used.
	PlanGeneration uint64
	// DeliveredAt is the delivery time on the guard clock.
	DeliveredAt time.Time
}

// Key returns the dedup key of the delivery.
func (d OverlapDelivery) Key() OverlapKey {
	return OverlapKey{Producer: d.Producer, DatagramID: d.DatagramID, Receiver: d.Receiver}
}

// OverlapConfig configures an OverlapGuard. Field names cover the common
// window/duration vocabulary used by callers.
type OverlapConfig struct {
	// Window is the configured overlap window.
	Window time.Duration
	// OverlapWindow and DedupWindow are alternative names for Window.
	OverlapWindow time.Duration
	DedupWindow   time.Duration
	// TTL is another alternative name for the window.
	TTL time.Duration
	// Clock supplies deterministic time. A func() time.Time or any Clock is
	// accepted by the flexible constructor.
	Clock any
	// MaxEntries bounds remembered deliveries; <=0 uses DefaultOverlapEntries.
	MaxEntries int
}

func (c OverlapConfig) window() time.Duration {
	switch {
	case c.Window > 0:
		return c.Window
	case c.OverlapWindow > 0:
		return c.OverlapWindow
	case c.DedupWindow > 0:
		return c.DedupWindow
	case c.TTL > 0:
		return c.TTL
	default:
		return DefaultOverlapWindow
	}
}

func (c OverlapConfig) clock() func() time.Time {
	switch clock := c.Clock.(type) {
	case nil:
		return func() time.Time { return time.Now().UTC() }
	case func() time.Time:
		if clock == nil {
			return func() time.Time { return time.Now().UTC() }
		}
		return clock
	case Clock:
		return clock.Now
	default:
		return func() time.Time { return time.Now().UTC() }
	}
}

// OverlapGuard is the shared, bounded, time-windowed memory of successful
// deliveries observed at the two ingress points during an upstream switchover.
//
// The guard is deliberately keyed per receiver: an entry exists only for
// recipients that the recording ingress's plan actually allowed and reached
// successfully. Consequently the intersection semantics fall out of the data:
// a recipient allowed by both plans finds a peer entry and is suppressed at the
// second ingress; a recipient allowed only by the second plan has no entry and
// is delivered normally. Different producers with the same datagram ID use
// different keys and never interfere.
//
// OverlapGuard is safe for concurrent use.
type OverlapGuard struct {
	mu      sync.Mutex
	window  time.Duration
	clock   func() time.Time
	limit   int
	entries map[OverlapKey]OverlapDelivery
}

// NewOverlapGuard creates a guard with the given overlap window and the real
// UTC clock. A non-positive window falls back to DefaultOverlapWindow.
//
// The constructor is also flexible for callers that pass a clock function or
// an OverlapConfig: NewOverlapGuard(window), NewOverlapGuard(window, clock),
// NewOverlapGuard(OverlapConfig{...}) and NewOverlapGuard() all work.
func NewOverlapGuard(args ...any) *OverlapGuard {
	cfg := OverlapConfig{}
	for _, arg := range args {
		switch value := arg.(type) {
		case time.Duration:
			if cfg.Window == 0 {
				cfg.Window = value
			}
		case func() time.Time:
			cfg.Clock = value
		case Clock:
			cfg.Clock = value
		case OverlapConfig:
			cfg = mergeOverlapConfig(cfg, value)
		case *OverlapConfig:
			if value != nil {
				cfg = mergeOverlapConfig(cfg, *value)
			}
		}
	}
	return NewOverlapGuardFromConfig(cfg)
}

func mergeOverlapConfig(base, override OverlapConfig) OverlapConfig {
	if override.Window != 0 {
		base.Window = override.Window
	}
	if override.OverlapWindow != 0 {
		base.OverlapWindow = override.OverlapWindow
	}
	if override.DedupWindow != 0 {
		base.DedupWindow = override.DedupWindow
	}
	if override.TTL != 0 {
		base.TTL = override.TTL
	}
	if override.Clock != nil {
		base.Clock = override.Clock
	}
	if override.MaxEntries > 0 {
		base.MaxEntries = override.MaxEntries
	}
	return base
}

// NewOverlapGuardWithClock creates a guard with an explicit clock function.
func NewOverlapGuardWithClock(window time.Duration, clock func() time.Time) *OverlapGuard {
	return NewOverlapGuardFromConfig(OverlapConfig{Window: window, Clock: clock})
}

// NewOverlapGuardClock accepts a Clock value (such as *queries.ManualClock).
func NewOverlapGuardClock(window time.Duration, clock Clock) *OverlapGuard {
	return NewOverlapGuardFromConfig(OverlapConfig{Window: window, Clock: clock})
}

// NewOverlapGuardFromConfig creates a guard from a configuration value.
func NewOverlapGuardFromConfig(cfg OverlapConfig) *OverlapGuard {
	limit := cfg.MaxEntries
	if limit <= 0 {
		limit = DefaultOverlapEntries
	}
	return &OverlapGuard{
		window:  cfg.window(),
		clock:   cfg.clock(),
		limit:   limit,
		entries: make(map[OverlapKey]OverlapDelivery),
	}
}

// Window returns the configured overlap window.
func (g *OverlapGuard) Window() time.Duration {
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.window
}

// ClockNow returns the guard's current clock time in UTC.
func (g *OverlapGuard) ClockNow() time.Time { return g.clock().UTC() }

// Check reports a live peer delivery for the triple at the guard clock time.
// A delivery older than the window is treated as absent and evicted.
func (g *OverlapGuard) Check(producer, datagramID, receiver string) (OverlapDelivery, bool) {
	return g.CheckAt(g.clock().UTC(), OverlapKey{Producer: producer, DatagramID: datagramID, Receiver: receiver})
}

// CheckKey is the key-based form of Check.
func (g *OverlapGuard) CheckKey(key OverlapKey) (OverlapDelivery, bool) {
	return g.CheckAt(g.clock().UTC(), key)
}

// CheckAt evaluates the key at an explicit time. Engine-driven forwarding passes
// its own clock time here so deterministic manual clocks govern the window.
func (g *OverlapGuard) CheckAt(now time.Time, key OverlapKey) (OverlapDelivery, bool) {
	if now.IsZero() {
		now = g.clock().UTC()
	} else {
		now = now.UTC()
	}
	g.mu.Lock()
	defer g.mu.Unlock()
	record, ok := g.entries[key]
	if !ok {
		return OverlapDelivery{}, false
	}
	if g.isExpiredLocked(record, now) {
		delete(g.entries, key)
		return OverlapDelivery{}, false
	}
	return record, true
}

// Has reports whether a live peer delivery exists for the triple.
func (g *OverlapGuard) Has(producer, datagramID, receiver string) bool {
	_, ok := g.Check(producer, datagramID, receiver)
	return ok
}

// Record remembers a successful delivery. A zero DeliveredAt is stamped with
// the guard clock; callers driven by an engine normally supply the engine time.
func (g *OverlapGuard) Record(delivery OverlapDelivery) {
	if delivery.DeliveredAt.IsZero() {
		delivery.DeliveredAt = g.clock().UTC()
	} else {
		delivery.DeliveredAt = delivery.DeliveredAt.UTC()
	}
	g.mu.Lock()
	defer g.mu.Unlock()
	g.entries[delivery.Key()] = delivery
	g.evictLocked()
}

// RecordAt records a delivery with an explicit timestamp.
func (g *OverlapGuard) RecordAt(now time.Time, delivery OverlapDelivery) {
	if now.IsZero() {
		now = g.clock().UTC()
	}
	delivery.DeliveredAt = now.UTC()
	g.Record(delivery)
}

// Remember is the field-level convenience form of Record.
func (g *OverlapGuard) Remember(producer, datagramID, receiver, ingress string, generation uint64, deliveredAt time.Time) {
	g.Record(OverlapDelivery{
		Producer:       producer,
		DatagramID:     datagramID,
		Receiver:       receiver,
		Ingress:        ingress,
		PlanGeneration: generation,
		DeliveredAt:    deliveredAt,
	})
}

// Prune removes expired entries using the guard clock and returns the count
// removed.
func (g *OverlapGuard) Prune() int { return g.PruneAt(g.clock().UTC()) }

// PruneAt removes entries expired relative to now and returns the count.
func (g *OverlapGuard) PruneAt(now time.Time) int {
	if now.IsZero() {
		now = g.clock().UTC()
	}
	now = now.UTC()
	g.mu.Lock()
	defer g.mu.Unlock()
	removed := 0
	for key, record := range g.entries {
		if g.isExpiredLocked(record, now) {
			delete(g.entries, key)
			removed++
		}
	}
	return removed
}

// Len returns the number of remembered entries (including not-yet-swept
// expired ones until the next Check/Prune).
func (g *OverlapGuard) Len() int {
	g.mu.Lock()
	defer g.mu.Unlock()
	return len(g.entries)
}

// LiveLen returns the number of entries still inside the window at now.
func (g *OverlapGuard) LiveLen(now time.Time) int {
	if now.IsZero() {
		now = g.clock().UTC()
	}
	now = now.UTC()
	g.mu.Lock()
	defer g.mu.Unlock()
	count := 0
	for _, record := range g.entries {
		if !g.isExpiredLocked(record, now) {
			count++
		}
	}
	return count
}

// Snapshot returns a sorted copy of all remembered deliveries.
func (g *OverlapGuard) Snapshot() []OverlapDelivery {
	g.mu.Lock()
	records := make([]OverlapDelivery, 0, len(g.entries))
	for _, record := range g.entries {
		records = append(records, record)
	}
	g.mu.Unlock()
	sort.Slice(records, func(i, j int) bool {
		if !records[i].DeliveredAt.Equal(records[j].DeliveredAt) {
			return records[i].DeliveredAt.Before(records[j].DeliveredAt)
		}
		if records[i].Producer != records[j].Producer {
			return records[i].Producer < records[j].Producer
		}
		if records[i].DatagramID != records[j].DatagramID {
			return records[i].DatagramID < records[j].DatagramID
		}
		return records[i].Receiver < records[j].Receiver
	})
	return records
}

// Reset drops all remembered overlap state.
func (g *OverlapGuard) Reset() {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.entries = make(map[OverlapKey]OverlapDelivery)
}

func (g *OverlapGuard) isExpiredLocked(record OverlapDelivery, now time.Time) bool {
	if record.DeliveredAt.IsZero() {
		return false
	}
	// Equality with the window boundary is still inside the overlap window.
	return now.Sub(record.DeliveredAt) > g.window
}

// evictLocked keeps the map at or below the configured bound. Caller holds g.mu.
func (g *OverlapGuard) evictLocked() {
	if len(g.entries) <= g.limit {
		return
	}
	now := g.clock().UTC()
	for key, record := range g.entries {
		if g.isExpiredLocked(record, now) {
			delete(g.entries, key)
		}
	}
	for len(g.entries) > g.limit {
		var oldestKey OverlapKey
		var oldestAt time.Time
		haveOldest := false
		for key, record := range g.entries {
			if !haveOldest || record.DeliveredAt.Before(oldestAt) {
				oldestKey = key
				oldestAt = record.DeliveredAt
				haveOldest = true
			}
		}
		if !haveOldest {
			return
		}
		delete(g.entries, oldestKey)
	}
}

// Compatibility aliases for the cross-ingress overlap coordinator under the
// switchover / deduplication vocabulary used across the task series.
type (
	OverlapDeduper     = OverlapGuard
	OverlapDedup       = OverlapGuard
	CrossIngressGuard  = OverlapGuard
	CrossIngressDedup  = OverlapGuard
	SwitchoverGuard    = OverlapGuard
	SwitchoverDedup    = OverlapGuard
	OverlapTracker     = OverlapGuard
	IngressDedup       = OverlapGuard
	OverlapWindowGuard = OverlapGuard
)

// The alias constructors accept the same flexible argument forms as
// NewOverlapGuard (window duration, clock function/Clock, config value or
// pointer), so callers written against either vocabulary can wire them exactly
// like the canonical constructor.
func NewOverlapDeduper(args ...any) *OverlapGuard    { return NewOverlapGuard(args...) }
func NewOverlapDedup(args ...any) *OverlapGuard      { return NewOverlapGuard(args...) }
func NewOverlapDedupGuard(args ...any) *OverlapGuard { return NewOverlapGuard(args...) }
func NewCrossIngressGuard(args ...any) *OverlapGuard { return NewOverlapGuard(args...) }
func NewCrossIngressDedup(args ...any) *OverlapGuard { return NewOverlapGuard(args...) }
func NewCrossIngressDeduper(args ...any) *OverlapGuard {
	return NewOverlapGuard(args...)
}
func NewSwitchoverGuard(args ...any) *OverlapGuard { return NewOverlapGuard(args...) }
func NewSwitchoverDedup(args ...any) *OverlapGuard { return NewOverlapGuard(args...) }
func NewSwitchoverDeduper(args ...any) *OverlapGuard {
	return NewOverlapGuard(args...)
}
func NewOverlapTracker(args ...any) *OverlapGuard { return NewOverlapGuard(args...) }
func NewOverlapWindowGuard(args ...any) *OverlapGuard {
	return NewOverlapGuard(args...)
}
func NewIngressDedup(args ...any) *OverlapGuard   { return NewOverlapGuard(args...) }
func NewIngressDeduper(args ...any) *OverlapGuard { return NewOverlapGuard(args...) }
func NewIngressDuplicateGuard(args ...any) *OverlapGuard {
	return NewOverlapGuard(args...)
}
func NewDedupGuard(args ...any) *OverlapGuard { return NewOverlapGuard(args...) }
func NewDeduper(args ...any) *OverlapGuard    { return NewOverlapGuard(args...) }

// Decision-vocabulary aliases for the membership test. All of these report
// whether a live peer delivery already occupies the (producer, datagram ID,
// receiver) key inside the window; true means the current ingress must suppress
// its own delivery.
func (g *OverlapGuard) IsDuplicate(producer, datagramID, receiver string) bool {
	return g.Has(producer, datagramID, receiver)
}

// IsDuplicateKey is the key-based form of IsDuplicate.
func (g *OverlapGuard) IsDuplicateKey(key OverlapKey) bool { return g.HasKey(key) }

// Seen reports whether the triple has a live remembered delivery.
func (g *OverlapGuard) Seen(producer, datagramID, receiver string) bool {
	return g.Has(producer, datagramID, receiver)
}

// SeenKey is the key-based form of Seen.
func (g *OverlapGuard) SeenKey(key OverlapKey) bool { return g.HasKey(key) }

// HasKey reports whether a live entry exists for key.
func (g *OverlapGuard) HasKey(key OverlapKey) bool {
	_, ok := g.CheckKey(key)
	return ok
}

// ShouldSuppress is the explicit suppression decision used by ingress loops.
func (g *OverlapGuard) ShouldSuppress(producer, datagramID, receiver string) bool {
	return g.Has(producer, datagramID, receiver)
}

// ShouldSuppressKey is the key-based form of ShouldSuppress.
func (g *OverlapGuard) ShouldSuppressKey(key OverlapKey) bool { return g.HasKey(key) }

// Allow reports whether the triple is free of a live peer delivery, i.e. the
// current ingress may deliver it.
func (g *OverlapGuard) Allow(producer, datagramID, receiver string) bool {
	return !g.Has(producer, datagramID, receiver)
}

// AllowKey is the key-based form of Allow.
func (g *OverlapGuard) AllowKey(key OverlapKey) bool { return !g.HasKey(key) }

// CheckDuplicate returns the remembered peer delivery and true when the key is
// already occupied inside the window.
func (g *OverlapGuard) CheckDuplicate(producer, datagramID, receiver string) (OverlapDelivery, bool) {
	return g.Check(producer, datagramID, receiver)
}

// MarkDelivered records a successful delivery; it is the event-vocabulary alias
// of Record.
func (g *OverlapGuard) MarkDelivered(delivery OverlapDelivery) { g.Record(delivery) }

// Observe is the ingestion-vocabulary alias of Record.
func (g *OverlapGuard) Observe(delivery OverlapDelivery) { g.Record(delivery) }

// RememberKey is the key-based convenience form of Remember.
func (g *OverlapGuard) RememberKey(key OverlapKey, ingress string, generation uint64, deliveredAt time.Time) {
	g.Remember(key.Producer, key.DatagramID, key.Receiver, ingress, generation, deliveredAt)
}
