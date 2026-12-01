package forward

import (
	"errors"
	"fmt"
	"sync"
	"time"

	"groupferry/filters"
)

type Engine struct {
	store    Publisher
	sink     Sink
	clock    func() time.Time
	mu       sync.Mutex
	receipts []Receipt
	seen     map[string]uint64
	limit    int

	// Overlap is the optional shared cross-ingress overlap guard. When set, a
	// recipient whose (Producer, DatagramID, Receiver) was already delivered
	// successfully by another ingress inside the overlap window is skipped at
	// this engine instead of being delivered again.
	Overlap *OverlapGuard
	// OverlapGuard is a vocabulary-alias mirror of Overlap; the wiring setters
	// keep both in sync and Forward falls back to it when Overlap is nil.
	OverlapGuard *OverlapGuard
	// Ingress is the stable name of this engine's data entry point, attached
	// to receipts and overlap evidence. Empty means an unnamed/default ingress.
	Ingress string
	// IngressID is a vocabulary-alias mirror of Ingress.
	IngressID string
}

// overlapGuardLocked returns the configured guard, honoring the OverlapGuard
// field alias. Caller must hold e.mu (or be in a path that snapshots under it).
func (e *Engine) overlapGuardLocked() *OverlapGuard {
	if e.Overlap != nil {
		return e.Overlap
	}
	return e.OverlapGuard
}

// ingressNameLocked returns the configured ingress name, honoring the
// IngressID field alias.
func (e *Engine) ingressNameLocked() string {
	if e.Ingress != "" {
		return e.Ingress
	}
	return e.IngressID
}

func NewEngine(store Publisher, sink Sink, clock func() time.Time) (*Engine, error) {
	if store == nil || sink == nil {
		return nil, errors.New("forward engine requires plan store and sink")
	}
	if clock == nil {
		clock = func() time.Time { return time.Now().UTC() }
	}
	return &Engine{store: store, sink: sink, clock: clock, seen: make(map[string]uint64), limit: 16384}, nil
}

// SetIngress names the data entry point represented by this engine.
func (e *Engine) SetIngress(ingress string) *Engine {
	e.mu.Lock()
	e.Ingress = ingress
	e.IngressID = ingress
	e.mu.Unlock()
	return e
}

// SetIngressID is the vocabulary alias for SetIngress.
func (e *Engine) SetIngressID(ingressID string) *Engine { return e.SetIngress(ingressID) }

// IngressName returns the configured ingress name.
func (e *Engine) IngressName() string {
	e.mu.Lock()
	defer e.mu.Unlock()
	return e.ingressNameLocked()
}

// SetOverlap attaches the shared cross-ingress overlap guard and labels this
// engine with its ingress name. It returns the engine for fluent wiring.
func (e *Engine) SetOverlap(guard *OverlapGuard, ingress string) *Engine {
	e.mu.Lock()
	e.Overlap = guard
	e.OverlapGuard = guard
	e.Ingress = ingress
	e.IngressID = ingress
	e.mu.Unlock()
	return e
}

// SetOverlapGuard attaches the shared guard without changing the ingress
// name. It returns the engine for fluent wiring.
func (e *Engine) SetOverlapGuard(guard *OverlapGuard) *Engine {
	e.mu.Lock()
	e.Overlap = guard
	e.OverlapGuard = guard
	e.mu.Unlock()
	return e
}

// EnableOverlap / WithOverlap / AttachOverlap / UseOverlap are vocabulary
// aliases for SetOverlap.
func (e *Engine) EnableOverlap(guard *OverlapGuard, ingress string) *Engine {
	return e.SetOverlap(guard, ingress)
}

func (e *Engine) WithOverlap(guard *OverlapGuard, ingress string) *Engine {
	return e.SetOverlap(guard, ingress)
}

func (e *Engine) AttachOverlap(guard *OverlapGuard, ingress string) *Engine {
	return e.SetOverlap(guard, ingress)
}

func (e *Engine) UseOverlap(guard *OverlapGuard, ingress string) *Engine {
	return e.SetOverlap(guard, ingress)
}

// NewIngressEngine builds an engine wired to a shared overlap guard and labeled
// with the given ingress name. Two ingress engines constructed with the same
// guard coordinate switchover deduplication.
func NewIngressEngine(store Publisher, sink Sink, clock func() time.Time, ingress string, guard *OverlapGuard) (*Engine, error) {
	engine, err := NewEngine(store, sink, clock)
	if err != nil {
		return nil, err
	}
	engine.SetOverlap(guard, ingress)
	return engine, nil
}

// NewOverlapEngine is an alias for NewIngressEngine.
func NewOverlapEngine(store Publisher, sink Sink, clock func() time.Time, ingress string, guard *OverlapGuard) (*Engine, error) {
	return NewIngressEngine(store, sink, clock, ingress, guard)
}

// dedupKey scopes the per-engine once-per-ID effect by producer identity.
func dedupKey(datagram Datagram) string {
	return datagram.ProducerIdentity() + "\x00" + datagram.ID
}

func (e *Engine) Forward(datagram Datagram) (Result, error) {
	e.mu.Lock()
	ingress := e.ingressNameLocked()
	e.mu.Unlock()
	return e.forward(datagram, ingress)
}

// ForwardAs forwards a datagram while attributing the pass to the given
// ingress name, without changing the engine's configured default ingress.
// This is useful when one engine fronts several labeled entry points.
func (e *Engine) ForwardAs(ingress string, datagram Datagram) (Result, error) {
	return e.forward(datagram, ingress)
}

func (e *Engine) forward(datagram Datagram, ingress string) (Result, error) {
	if datagram.ID == "" {
		return Result{}, errors.New("datagram ID is required")
	}
	if !datagram.Group.IsValid() || !datagram.Group.IsMulticast() {
		return Result{}, errors.New("datagram group must be multicast")
	}
	if !datagram.Source.IsValid() || datagram.Source.IsMulticast() {
		return Result{}, errors.New("datagram source must be unicast")
	}
	key := filters.PlanKey{Interface: datagram.Interface, Group: datagram.Group.Unmap(), Source: datagram.Source.Unmap()}
	plan, exists := e.store.Current(key)
	if !exists {
		return Result{DatagramID: datagram.ID}, fmt.Errorf("no forwarding plan for %s/%s/%s", key.Interface, key.Group, key.Source)
	}
	producer := datagram.ProducerIdentity()
	seenKey := dedupKey(datagram)
	e.mu.Lock()
	overlap := e.overlapGuardLocked()
	if generation, duplicate := e.seen[seenKey]; duplicate {
		e.mu.Unlock()
		if generation != plan.Generation {
			return Result{}, errors.New("datagram ID reused across plan generations")
		}
		return Result{DatagramID: datagram.ID, PlanGeneration: generation}, nil
	}
	e.seen[seenKey] = plan.Generation
	e.mu.Unlock()
	now := e.clock().UTC()
	result := Result{DatagramID: datagram.ID, PlanGeneration: plan.Generation}
	for _, recipient := range plan.Recipients {
		receiver := recipient.Key.Receiver
		receipt := Receipt{
			DatagramID: datagram.ID, PlanGeneration: plan.Generation, Interface: datagram.Interface,
			Group: datagram.Group.Unmap(), Source: datagram.Source.Unmap(), Receiver: receiver,
			At: now, RuleReason: recipient.Verdict.Reason, Producer: producer, Ingress: ingress,
		}
		// Cross-ingress overlap suppression. The guard only contains successful
		// deliveries from the other ingress (or an earlier pass of this one),
		// so a live hit means this common recipient has already received the
		// datagram exactly once. Recipients absent from the peer's plan never
		// have an entry and are delivered here.
		if overlap != nil {
			if peer, hit := overlap.CheckAt(now, OverlapKey{Producer: producer, DatagramID: datagram.ID, Receiver: receiver}); hit {
				receipt.Status = ReceiptSkipped
				receipt.CrossIngress = true
				receipt.Suppressed = true
				receipt.Duplicate = true
				receipt.Overlap = true
				receipt.Deduplicated = true
				receipt.Deduped = true
				receipt.DeliveredBy = peer.Ingress
				receipt.PeerIngress = peer.Ingress
				receipt.OtherIngress = peer.Ingress
				receipt.Peer = peer.Ingress
				receipt.PeerID = peer.Ingress
				receipt.PeerDeliveredAt = peer.DeliveredAt
				receipt.OverlapAt = peer.DeliveredAt
				result.Receipts = append(result.Receipts, receipt)
				e.record(receipt)
				continue
			}
		}
		if err := e.sink.Deliver(CloneDatagram(datagram), receiver); err != nil {
			receipt.Status = ReceiptFailed
			receipt.Error = err.Error()
		} else {
			receipt.Status = ReceiptDelivered
			receipt.Bytes = len(datagram.Payload)
			// Record only successful deliveries: a failed peer delivery must
			// not suppress the second ingress's attempt.
			if overlap != nil {
				overlap.RecordAt(now, OverlapDelivery{
					Producer:       producer,
					DatagramID:     datagram.ID,
					Receiver:       receiver,
					Ingress:        ingress,
					PlanGeneration: plan.Generation,
					DeliveredAt:    now,
				})
			}
		}
		result.Receipts = append(result.Receipts, receipt)
		e.record(receipt)
	}
	return result, nil
}

func (e *Engine) Receipts(after int) []Receipt {
	e.mu.Lock()
	defer e.mu.Unlock()
	if after < 0 {
		after = 0
	}
	if after >= len(e.receipts) {
		return nil
	}
	return append([]Receipt(nil), e.receipts[after:]...)
}

func (e *Engine) record(receipt Receipt) {
	e.mu.Lock()
	defer e.mu.Unlock()
	e.receipts = append(e.receipts, CloneReceipt(receipt))
	if len(e.receipts) > e.limit {
		e.receipts = append([]Receipt(nil), e.receipts[len(e.receipts)-e.limit:]...)
	}
}

// MemorySink is deterministic for tests and demonstrations while exercising
// the same fan-out path as the UDP sink.
type MemorySink struct {
	mu       sync.Mutex
	messages map[string][]Datagram
	failures map[string]error
}

func NewMemorySink() *MemorySink {
	return &MemorySink{messages: make(map[string][]Datagram), failures: make(map[string]error)}
}
func (s *MemorySink) Deliver(datagram Datagram, receiver string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := s.failures[receiver]; err != nil {
		return err
	}
	s.messages[receiver] = append(s.messages[receiver], CloneDatagram(datagram))
	return nil
}
func (s *MemorySink) Fail(receiver string, err error) {
	s.mu.Lock()
	if err == nil {
		delete(s.failures, receiver)
	} else {
		s.failures[receiver] = err
	}
	s.mu.Unlock()
}
func (s *MemorySink) Messages(receiver string) []Datagram {
	s.mu.Lock()
	defer s.mu.Unlock()
	items := s.messages[receiver]
	result := make([]Datagram, len(items))
	for i := range items {
		result[i] = CloneDatagram(items[i])
	}
	return result
}
