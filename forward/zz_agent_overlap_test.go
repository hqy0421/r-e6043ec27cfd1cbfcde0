package forward

import (
	"errors"
	"net/netip"
	"testing"
	"time"

	"groupferry/filters"
	"groupferry/listeners"
)

type agentS11Clock struct{ t time.Time }

func (c *agentS11Clock) Now() time.Time          { return c.t }
func (c *agentS11Clock) Advance(d time.Duration) { c.t = c.t.Add(d) }

func agentS11Group() netip.Addr  { return netip.MustParseAddr("239.11.0.1") }
func agentS11Source() netip.Addr { return netip.MustParseAddr("198.51.100.7") }

func agentS11Plan(generation uint64, receivers ...string) filters.Plan {
	group, source := agentS11Group(), agentS11Source()
	plan := filters.Plan{
		Generation: generation, BuiltAt: time.Unix(1000, 0).UTC(),
		Key: filters.PlanKey{Interface: "switch0", Group: group, Source: source},
	}
	for _, receiver := range receivers {
		plan.Recipients = append(plan.Recipients, filters.Recipient{
			Key:     listeners.Key{Interface: "switch0", Group: group, Receiver: receiver},
			Verdict: filters.Verdict{Eligible: true, Reason: "included-source"},
		})
	}
	return plan
}

func agentS11Datagram(producer, id string) Datagram {
	return Datagram{
		Producer: producer, ID: id, Interface: "switch0",
		Group: agentS11Group(), Source: agentS11Source(), Payload: []byte("payload-" + id),
	}
}

func agentS11ReceiptByReceiver(result Result) map[string]Receipt {
	out := make(map[string]Receipt, len(result.Receipts))
	for _, receipt := range result.Receipts {
		out[receipt.Receiver] = receipt
	}
	return out
}

// The core switchover contract: common recipients are delivered exactly once
// across the two ingress plans inside the overlap window; second-ingress-only
// recipients still receive.
func TestAgentS11OverlapCommonRecipientsDeliveredOnce(t *testing.T) {
	clock := &agentS11Clock{t: time.Unix(2000, 0).UTC()}
	guard := NewOverlapGuardWithClock(5*time.Second, clock.Now)
	storeA, storeB := NewPlanStore(), NewPlanStore()
	if err := storeA.Publish(agentS11Plan(1, "alpha", "beta")); err != nil {
		t.Fatal(err)
	}
	if err := storeB.Publish(agentS11Plan(1, "beta", "gamma")); err != nil {
		t.Fatal(err)
	}
	sink := NewMemorySink()
	engA, err := NewIngressEngine(storeA, sink, clock.Now, "ingress-a", guard)
	if err != nil {
		t.Fatal(err)
	}
	engB, err := NewIngressEngine(storeB, sink, clock.Now, "ingress-b", guard)
	if err != nil {
		t.Fatal(err)
	}
	datagram := agentS11Datagram("producer-x", "dg-1")

	resultA, err := engA.Forward(datagram)
	if err != nil {
		t.Fatal(err)
	}
	if len(resultA.Receipts) != 2 {
		t.Fatalf("ingress A receipts=%d", len(resultA.Receipts))
	}
	if got := len(sink.Messages("alpha")); got != 1 {
		t.Fatalf("alpha messages after A=%d, want 1", got)
	}
	if got := len(sink.Messages("beta")); got != 1 {
		t.Fatalf("beta messages after A=%d, want 1", got)
	}

	clock.Advance(2 * time.Second) // inside the 5s overlap window
	resultB, err := engB.Forward(datagram)
	if err != nil {
		t.Fatal(err)
	}
	byReceiver := agentS11ReceiptByReceiver(resultB)
	beta, ok := byReceiver["beta"]
	if !ok {
		t.Fatalf("ingress B missing beta receipt: %#v", resultB.Receipts)
	}
	if beta.Status != ReceiptSkipped || !beta.CrossIngress {
		t.Fatalf("beta receipt should be cross-ingress skip, got %#v", beta)
	}
	if beta.DeliveredBy != "ingress-a" || beta.PeerIngress != "ingress-a" || beta.OtherIngress != "ingress-a" {
		t.Fatalf("beta peer evidence wrong: %#v", beta)
	}
	if peer, cross := beta.CrossIngressEvidence(); !cross || peer != "ingress-a" {
		t.Fatalf("CrossIngressEvidence=%q,%v", peer, cross)
	}
	gamma, ok := byReceiver["gamma"]
	if !ok || gamma.Status != ReceiptDelivered {
		t.Fatalf("gamma should be delivered by B, got %#v", gamma)
	}
	// Real receiver-side truth: the common recipient got one copy total; the
	// B-only recipient got its copy; A-only recipient is untouched by B.
	if got := len(sink.Messages("beta")); got != 1 {
		t.Fatalf("beta messages after B=%d, want exactly 1", got)
	}
	if got := len(sink.Messages("gamma")); got != 1 {
		t.Fatalf("gamma messages=%d, want 1", got)
	}
	if got := len(sink.Messages("alpha")); got != 1 {
		t.Fatalf("alpha messages=%d, want 1", got)
	}
	// Guard remembers one entry per actually-delivered recipient.
	if got := guard.Len(); got != 3 { // alpha, beta from A; gamma from B
		t.Fatalf("guard entries=%d, want 3", got)
	}
}

// Same datagram ID from a different producer is an independent dedup scope.
func TestAgentS11OverlapSameIDDifferentProducersIndependent(t *testing.T) {
	clock := &agentS11Clock{t: time.Unix(3000, 0).UTC()}
	guard := NewOverlapGuardWithClock(10*time.Second, clock.Now)
	store := NewPlanStore()
	_ = store.Publish(agentS11Plan(1, "beta"))
	sink := NewMemorySink()
	eng, _ := NewIngressEngine(store, sink, clock.Now, "ingress-b", guard)

	if _, err := eng.Forward(agentS11Datagram("producer-a", "same-id")); err != nil {
		t.Fatal(err)
	}
	if _, err := eng.Forward(agentS11Datagram("producer-b", "same-id")); err != nil {
		t.Fatal(err)
	}
	if got := len(sink.Messages("beta")); got != 2 {
		t.Fatalf("beta messages=%d, want 2 for distinct producers", got)
	}
	if guard.Len() != 2 {
		t.Fatalf("guard entries=%d, want 2", guard.Len())
	}
}

// The overlap window expires: after it, the second ingress delivers the common
// recipient again. The exact boundary is still inside the window.
func TestAgentS11OverlapWindowExpiryAndBoundary(t *testing.T) {
	t.Run("expired", func(t *testing.T) {
		clock := &agentS11Clock{t: time.Unix(4000, 0).UTC()}
		guard := NewOverlapGuardWithClock(5*time.Second, clock.Now)
		storeA, storeB := NewPlanStore(), NewPlanStore()
		_ = storeA.Publish(agentS11Plan(1, "beta"))
		_ = storeB.Publish(agentS11Plan(1, "beta"))
		sink := NewMemorySink()
		engA, _ := NewIngressEngine(storeA, sink, clock.Now, "a", guard)
		engB, _ := NewIngressEngine(storeB, sink, clock.Now, "b", guard)
		d := agentS11Datagram("p", "d")
		if _, err := engA.Forward(d); err != nil {
			t.Fatal(err)
		}
		clock.Advance(6 * time.Second)
		resultB, err := engB.Forward(d)
		if err != nil {
			t.Fatal(err)
		}
		beta := agentS11ReceiptByReceiver(resultB)["beta"]
		if beta.Status != ReceiptDelivered {
			t.Fatalf("after window expiry beta should deliver, got %#v", beta)
		}
		if got := len(sink.Messages("beta")); got != 2 {
			t.Fatalf("beta messages=%d, want 2 (one per ingress after expiry)", got)
		}
	})
	t.Run("boundary inclusive", func(t *testing.T) {
		clock := &agentS11Clock{t: time.Unix(4100, 0).UTC()}
		guard := NewOverlapGuardWithClock(5*time.Second, clock.Now)
		storeA, storeB := NewPlanStore(), NewPlanStore()
		_ = storeA.Publish(agentS11Plan(1, "beta"))
		_ = storeB.Publish(agentS11Plan(1, "beta"))
		sink := NewMemorySink()
		engA, _ := NewIngressEngine(storeA, sink, clock.Now, "a", guard)
		engB, _ := NewIngressEngine(storeB, sink, clock.Now, "b", guard)
		d := agentS11Datagram("p", "d")
		if _, err := engA.Forward(d); err != nil {
			t.Fatal(err)
		}
		clock.Advance(5 * time.Second) // exactly the window
		resultB, err := engB.Forward(d)
		if err != nil {
			t.Fatal(err)
		}
		beta := agentS11ReceiptByReceiver(resultB)["beta"]
		if beta.Status != ReceiptSkipped || !beta.CrossIngress {
			t.Fatalf("at exact window boundary suppression should hold, got %#v", beta)
		}
		if got := len(sink.Messages("beta")); got != 1 {
			t.Fatalf("beta messages=%d, want 1", got)
		}
	})
}

// A failed peer delivery must not occupy the dedup memory; the second ingress
// still attempts and can succeed.
func TestAgentS11OverlapFailedPeerDeliveryDoesNotSuppress(t *testing.T) {
	clock := &agentS11Clock{t: time.Unix(5000, 0).UTC()}
	guard := NewOverlapGuardWithClock(5*time.Second, clock.Now)
	storeA, storeB := NewPlanStore(), NewPlanStore()
	_ = storeA.Publish(agentS11Plan(1, "alpha", "beta"))
	_ = storeB.Publish(agentS11Plan(1, "beta", "gamma"))
	sink := NewMemorySink()
	sink.Fail("beta", errors.New("beta socket closed"))
	engA, _ := NewIngressEngine(storeA, sink, clock.Now, "a", guard)
	engB, _ := NewIngressEngine(storeB, sink, clock.Now, "b", guard)
	d := agentS11Datagram("p", "d")
	resultA, err := engA.Forward(d)
	if err != nil {
		t.Fatal(err)
	}
	betaA := agentS11ReceiptByReceiver(resultA)["beta"]
	if betaA.Status != ReceiptFailed {
		t.Fatalf("A beta should fail, got %#v", betaA)
	}
	if guard.Has("p", "d", "beta") {
		t.Fatal("failed delivery must not be remembered as overlap evidence")
	}
	if !guard.Has("p", "d", "alpha") {
		t.Fatal("successful alpha delivery should be remembered")
	}
	// Recover beta on the shared sink before the second ingress pass.
	sink.Fail("beta", nil)
	clock.Advance(time.Second)
	resultB, err := engB.Forward(d)
	if err != nil {
		t.Fatal(err)
	}
	betaB := agentS11ReceiptByReceiver(resultB)["beta"]
	if betaB.Status != ReceiptDelivered {
		t.Fatalf("B beta should deliver after peer failure, got %#v", betaB)
	}
	gammaB := agentS11ReceiptByReceiver(resultB)["gamma"]
	if gammaB.Status != ReceiptDelivered {
		t.Fatalf("B gamma should deliver, got %#v", gammaB)
	}
	if got := len(sink.Messages("beta")); got != 1 {
		t.Fatalf("beta messages=%d, want 1 from the successful B attempt", got)
	}
}

// Disjoint recipient sets need no cross-ingress suppression at all.
func TestAgentS11OverlapDisjointPlansBothDeliver(t *testing.T) {
	clock := &agentS11Clock{t: time.Unix(6000, 0).UTC()}
	guard := NewOverlapGuardWithClock(5*time.Second, clock.Now)
	storeA, storeB := NewPlanStore(), NewPlanStore()
	_ = storeA.Publish(agentS11Plan(1, "alpha"))
	_ = storeB.Publish(agentS11Plan(1, "gamma"))
	sink := NewMemorySink()
	engA, _ := NewIngressEngine(storeA, sink, clock.Now, "a", guard)
	engB, _ := NewIngressEngine(storeB, sink, clock.Now, "b", guard)
	d := agentS11Datagram("p", "d")
	if _, err := engA.Forward(d); err != nil {
		t.Fatal(err)
	}
	resultB, err := engB.Forward(d)
	if err != nil {
		t.Fatal(err)
	}
	for _, receipt := range resultB.Receipts {
		if receipt.Status != ReceiptDelivered {
			t.Fatalf("disjoint plan recipient %s status=%s", receipt.Receiver, receipt.Status)
		}
	}
	if len(sink.Messages("alpha")) != 1 || len(sink.Messages("gamma")) != 1 {
		t.Fatalf("sink alpha=%d gamma=%d", len(sink.Messages("alpha")), len(sink.Messages("gamma")))
	}
}

// Order independence: if the second-configured ingress arrives first, the other
// one is suppressed for common recipients.
func TestAgentS11OverlapReverseOrder(t *testing.T) {
	clock := &agentS11Clock{t: time.Unix(7000, 0).UTC()}
	guard := NewOverlapGuardWithClock(5*time.Second, clock.Now)
	storeOld, storeNew := NewPlanStore(), NewPlanStore()
	_ = storeOld.Publish(agentS11Plan(1, "beta")) // old entry plan: common only
	_ = storeNew.Publish(agentS11Plan(1, "beta", "gamma"))
	sink := NewMemorySink()
	engOld, _ := NewIngressEngine(storeOld, sink, clock.Now, "old", guard)
	engNew, _ := NewIngressEngine(storeNew, sink, clock.Now, "new", guard)
	d := agentS11Datagram("p", "d")
	if _, err := engNew.Forward(d); err != nil { // new entry arrives first
		t.Fatal(err)
	}
	clock.Advance(time.Second)
	resultOld, err := engOld.Forward(d) // old entry gets the duplicate copy
	if err != nil {
		t.Fatal(err)
	}
	beta := agentS11ReceiptByReceiver(resultOld)["beta"]
	if beta.Status != ReceiptSkipped || beta.DeliveredBy != "new" {
		t.Fatalf("old ingress should be suppressed by new peer, got %#v", beta)
	}
	if len(sink.Messages("beta")) != 1 || len(sink.Messages("gamma")) != 1 {
		t.Fatalf("beta=%d gamma=%d", len(sink.Messages("beta")), len(sink.Messages("gamma")))
	}
}

// The per-engine once-per-(producer,ID) effect is preserved, while the producer
// dimension now separates same IDs.
func TestAgentS11EngineSeenScopedByProducer(t *testing.T) {
	clock := &agentS11Clock{t: time.Unix(8000, 0).UTC()}
	store := NewPlanStore()
	_ = store.Publish(agentS11Plan(1, "r"))
	sink := NewMemorySink()
	engine, _ := NewEngine(store, sink, clock.Now)
	d := agentS11Datagram("p", "id")
	if _, err := engine.Forward(d); err != nil {
		t.Fatal(err)
	}
	duplicate, err := engine.Forward(d)
	if err != nil {
		t.Fatal(err)
	}
	if len(duplicate.Receipts) != 0 {
		t.Fatalf("same producer+ID re-forward must be the idempotent empty result, got %#v", duplicate.Receipts)
	}
	otherProducer := agentS11Datagram("q", "id")
	if _, err := engine.Forward(otherProducer); err != nil {
		t.Fatal(err)
	}
	if got := len(sink.Messages("r")); got != 2 {
		t.Fatalf("receiver messages=%d, want 2 across distinct producers", got)
	}
}

func TestAgentS11ProducerIdentityFallbackToSource(t *testing.T) {
	d := Datagram{ID: "d", Source: agentS11Source()}
	if got := d.ProducerIdentity(); got != agentS11Source().Unmap().String() {
		t.Fatalf("fallback producer=%q", got)
	}
	d.Producer = "explicit"
	if got := d.ProducerIdentity(); got != "explicit" {
		t.Fatalf("explicit producer=%q", got)
	}
}

func TestAgentS11OverlapGuardWindowAndPrune(t *testing.T) {
	clock := &agentS11Clock{t: time.Unix(9000, 0).UTC()}
	guard := NewOverlapGuardFromConfig(OverlapConfig{Window: 3 * time.Second, Clock: clock.Now, MaxEntries: 10})
	key := MakeOverlapKey("p", "d", "r")
	guard.RecordAt(clock.Now(), OverlapDelivery{Producer: "p", DatagramID: "d", Receiver: "r", Ingress: "a", DeliveredAt: clock.Now()})
	if _, ok := guard.CheckKey(key); !ok {
		t.Fatal("fresh entry should hit")
	}

	expiredGuard := NewOverlapGuardFromConfig(OverlapConfig{Window: 3 * time.Second, Clock: clock.Now})
	expiredGuard.RecordAt(clock.Now(), OverlapDelivery{Producer: "p", DatagramID: "d", Receiver: "r", Ingress: "a"})
	clock.Advance(4 * time.Second)
	if _, ok := expiredGuard.CheckKey(key); ok {
		t.Fatal("expired entry should miss on check")
	}

	pruneGuard := NewOverlapGuardFromConfig(OverlapConfig{Window: 3 * time.Second, Clock: clock.Now})
	pruneGuard.Remember("p", "d", "r", "a", 1, time.Unix(9000, 0).UTC())
	if removed := pruneGuard.Prune(); removed != 1 {
		t.Fatalf("prune removed=%d, want 1", removed)
	}
	pruneGuard.RecordAt(clock.Now(), OverlapDelivery{Producer: "p2", DatagramID: "d", Receiver: "r", Ingress: "a"})
	snapshot := pruneGuard.Snapshot()
	if len(snapshot) != 1 || snapshot[0].Producer != "p2" {
		t.Fatalf("snapshot=%#v", snapshot)
	}
	pruneGuard.Reset()
	if pruneGuard.Len() != 0 {
		t.Fatal("reset did not clear guard")
	}
}

func TestAgentS11OverlapConstructorAliases(t *testing.T) {
	clock := &agentS11Clock{t: time.Unix(10000, 0).UTC()}
	guards := []*OverlapGuard{
		NewOverlapGuard(time.Second),
		NewOverlapGuard(time.Second, clock.Now),
		NewOverlapGuard(OverlapConfig{Window: time.Second, Clock: clock.Now}),
		NewOverlapDeduper(2 * time.Second),
		NewOverlapDedup(2 * time.Second),
		NewCrossIngressGuard(2 * time.Second),
		NewSwitchoverGuard(2 * time.Second),
		NewOverlapTracker(2 * time.Second),
		NewIngressDedup(2 * time.Second),
		NewOverlapGuardClock(3*time.Second, clock),
	}
	for i, guard := range guards {
		if guard == nil || guard.Window() <= 0 {
			t.Fatalf("alias constructor %d produced invalid guard", i)
		}
		// Zero DeliveredAt lets the guard stamp the record with its own clock,
		// so the check is always inside the window regardless of clock source.
		guard.Record(OverlapDelivery{Producer: "p", DatagramID: "d", Receiver: "r", Ingress: "a", PlanGeneration: 1})
		if !guard.Has("p", "d", "r") {
			t.Fatalf("alias constructor %d guard missing recorded entry", i)
		}
	}
	var _ *OverlapDeduper = guards[0]
	var _ *CrossIngressDedup = guards[1]
	var _ *SwitchoverDedup = guards[2]
}
