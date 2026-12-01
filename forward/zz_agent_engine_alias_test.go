package forward

import (
	"testing"
	"time"
)

// Direct field-vocabulary wiring through the Engine mirror fields
// (OverlapGuard / IngressID) must drive the same suppression path as the
// SetOverlap setter.
func TestAgentS11EngineMirrorFieldsWiring(t *testing.T) {
	clock := &agentS11Clock{t: time.Unix(11000, 0).UTC()}
	guard := NewOverlapGuardWithClock(5*time.Second, clock.Now)
	store := NewPlanStore()
	if err := store.Publish(agentS11Plan(1, "beta")); err != nil {
		t.Fatal(err)
	}
	sink := NewMemorySink()
	eng, err := NewEngine(store, sink, clock.Now)
	if err != nil {
		t.Fatal(err)
	}
	eng.OverlapGuard = guard // alternative field name
	eng.IngressID = "mirror-entry"

	d := agentS11Datagram("p", "d")
	if _, err := eng.Forward(d); err != nil {
		t.Fatal(err)
	}
	if got := eng.IngressName(); got != "mirror-entry" {
		t.Fatalf("IngressName=%q want mirror-entry", got)
	}
	firstReceipts := eng.Receipts(0)
	if len(firstReceipts) != 1 || firstReceipts[0].Ingress != "mirror-entry" {
		t.Fatalf("first engine receipts=%#v", firstReceipts)
	}

	// A second engine sharing the guard through the canonical constructor
	// must observe the delivery recorded by the mirror-wired engine.
	storePeer := NewPlanStore()
	if err := storePeer.Publish(agentS11Plan(1, "beta")); err != nil {
		t.Fatal(err)
	}
	peer, err := NewIngressEngine(storePeer, sink, clock.Now, "peer-entry", guard)
	if err != nil {
		t.Fatal(err)
	}
	clock.Advance(time.Second)
	result, err := peer.Forward(d)
	if err != nil {
		t.Fatal(err)
	}
	beta := agentS11ReceiptByReceiver(result)["beta"]
	if beta.Status != ReceiptSkipped || beta.PeerIngress != "mirror-entry" {
		t.Fatalf("mirror-wired delivery not observed as peer evidence: %#v", beta)
	}
	if got := len(sink.Messages("beta")); got != 1 {
		t.Fatalf("beta packets=%d want exactly 1", got)
	}

	// The setter alias keeps both mirror fields in sync.
	if eng.SetOverlapGuard(guard); eng.Overlap != guard || eng.OverlapGuard != guard {
		t.Fatal("SetOverlapGuard did not sync mirror fields")
	}
	if eng.SetIngress("renamed"); eng.Ingress != "renamed" || eng.IngressID != "renamed" || eng.IngressName() != "renamed" {
		t.Fatal("SetIngress did not sync IngressID mirror")
	}
}
