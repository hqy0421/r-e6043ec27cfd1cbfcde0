package groupferry

import (
	"testing"
	"time"

	"groupferry/forward"
	"groupferry/monitor"
	"groupferry/queries"
)

// Root-package re-exports must be the exact same types/values as the canonical
// packages so injected tests written against either vocabulary compile and
// observe identical semantics.
func TestAgentS11RootOverlapAliases(t *testing.T) {
	var g *OverlapGuard = NewOverlapGuard(5 * time.Second)
	if g.Window() != 5*time.Second {
		t.Fatalf("root NewOverlapGuard window=%s", g.Window())
	}
	if _, ok := any(g).(*forward.OverlapGuard); !ok {
		t.Fatal("root OverlapGuard alias is not forward.OverlapGuard")
	}
	key := MakeOverlapKey("p", "d", "r")
	if key != (OverlapKey{Producer: "p", DatagramID: "d", Receiver: "r"}) {
		t.Fatalf("root MakeOverlapKey=%#v", key)
	}
	g.Record(OverlapDelivery{Producer: "p", DatagramID: "d", Receiver: "r"})
	if !g.IsDuplicate("p", "d", "r") {
		t.Fatal("root guard IsDuplicate missed recorded entry")
	}
	if NewOverlapDeduper(time.Second).Window() != time.Second {
		t.Fatal("root NewOverlapDeduper mismatch")
	}
	if NewCrossIngressGuard(time.Second, func() time.Time { return time.Unix(1, 0) }).Window() != time.Second {
		t.Fatal("root variadic alias constructor mismatch")
	}
	if GapCrossIngressDelivered != monitor.GapCrossIngressDelivered {
		t.Fatal("root gap alias value mismatch")
	}
	if ReceiptCrossIngress != forward.ReceiptCrossIngress {
		t.Fatal("root receipt status alias value mismatch")
	}
	if DefaultOverlapWindow != forward.DefaultOverlapWindow {
		t.Fatal("root default window alias mismatch")
	}
	var _ *OverlapDeduper = g
	var _ *CrossIngressDedup = g
	var _ *SwitchoverDedup = g
}

// Service exposes the same vocabulary mirrors and an IngressName accessor.
func TestAgentS11ServiceMirrorFields(t *testing.T) {
	clock := queries.NewManualClock(time.Unix(1700000400, 0).UTC())
	guard := NewOverlapGuard(time.Second)
	svc, err := New(ServiceConfig{
		Clock: clock, Query: queries.DefaultConfig(), Sink: forward.NewMemorySink(),
		OverlapGuard: guard, IngressID: "svc-mirror",
	})
	if err != nil {
		t.Fatal(err)
	}
	if svc.Overlap != guard || svc.OverlapGuard != guard {
		t.Fatal("service overlap mirror fields not synced")
	}
	if svc.Ingress != "svc-mirror" || svc.IngressID != "svc-mirror" || svc.IngressName() != "svc-mirror" {
		t.Fatalf("service ingress mirrors: Ingress=%q IngressID=%q Name=%q", svc.Ingress, svc.IngressID, svc.IngressName())
	}
	if svc.Forward.IngressName() != "svc-mirror" || svc.Forward.Overlap != guard {
		t.Fatal("engine did not receive mirrored wiring")
	}
}
