package monitor

import (
	"net/netip"
	"testing"
	"time"

	"groupferry/filters"
	"groupferry/forward"
	"groupferry/listeners"
)

func s11MonitorPlan() filters.Plan {
	group := netip.MustParseAddr("239.11.0.2")
	source := netip.MustParseAddr("198.51.100.8")
	return filters.Plan{
		Generation: 7, BuiltAt: time.Unix(5000, 0).UTC(),
		Key: filters.PlanKey{Interface: "switch0", Group: group, Source: source},
		Recipients: []filters.Recipient{
			{Key: listeners.Key{Interface: "switch0", Group: group, Receiver: "beta"}, Verdict: filters.Verdict{Eligible: true, Reason: "included-source"}},
			{Key: listeners.Key{Interface: "switch0", Group: group, Receiver: "delta"}, Verdict: filters.Verdict{Eligible: true, Reason: "included-source"}},
		},
	}
}

// Reconciliation must place peer-delivered recipients in a distinct gap class
// while a recipient with no receipt remains missing-delivery.
func TestAgentS11ReconcileDistinguishesPeerDeliveryFromMissing(t *testing.T) {
	now := time.Unix(5001, 0).UTC()
	plan := s11MonitorPlan()
	receipts := []forward.Receipt{
		{
			DatagramID: "dg-1", Producer: "producer-x", PlanGeneration: 7,
			Interface: "switch0", Group: plan.Key.Group, Source: plan.Key.Source, Receiver: "beta",
			Status: forward.ReceiptSkipped, At: now, Ingress: "ingress-b",
			CrossIngress: true, DeliveredBy: "ingress-a", PeerIngress: "ingress-a",
			PeerDeliveredAt: now.Add(-2 * time.Second),
		},
		// delta intentionally has no receipt: this ingress genuinely missed it.
	}
	members := []listeners.Member{
		{Key: plan.Recipients[0].Key, Generation: 1, Reason: listeners.ReasonRefreshed},
		{Key: plan.Recipients[1].Key, Generation: 1, Reason: listeners.ReasonRefreshed},
	}
	report := New(func() time.Time { return now }).Reconcile(plan, "dg-1", receipts, members)

	if len(report.Gaps) != 2 {
		t.Fatalf("expected exactly cross+missing gaps, got %#v", report.Gaps)
	}
	var cross, missing *Gap
	for i := range report.Gaps {
		gap := &report.Gaps[i]
		switch gap.Kind {
		case GapCrossIngressDelivered:
			cross = gap
		case GapMissingDelivery:
			missing = gap
		}
	}
	if cross == nil {
		t.Fatalf("expected a %s gap, gaps=%#v", GapCrossIngressDelivered, report.Gaps)
	}
	if missing == nil {
		t.Fatalf("expected a %s gap for the unreceipted recipient, gaps=%#v", GapMissingDelivery, report.Gaps)
	}
	if cross.Receiver != "beta" || cross.PeerIngress != "ingress-a" || cross.Ingress != "ingress-b" {
		t.Fatalf("cross gap evidence wrong: %#v", cross)
	}
	if cross.Producer != "producer-x" {
		t.Fatalf("cross gap producer=%q", cross.Producer)
	}
	if missing.Receiver != "delta" {
		t.Fatalf("missing gap receiver=%q", missing.Receiver)
	}
	if report.CrossIngress != 1 || report.Missing != 1 || report.Delivered != 0 {
		t.Fatalf("counters cross=%d missing=%d delivered=%d", report.CrossIngress, report.Missing, report.Delivered)
	}
	if report.Expected != 2 {
		t.Fatalf("expected=%d want 2", report.Expected)
	}
}

// A normally delivered recipient counts as delivered and produces no gaps.
func TestAgentS11ReconcileNormalDeliveryStillCounted(t *testing.T) {
	now := time.Unix(5100, 0).UTC()
	plan := s11MonitorPlan()
	members := []listeners.Member{
		{Key: plan.Recipients[0].Key, Generation: 1},
		{Key: plan.Recipients[1].Key, Generation: 1},
	}
	receipts := []forward.Receipt{
		{DatagramID: "dg-1", PlanGeneration: 7, Receiver: "beta", Status: forward.ReceiptDelivered, At: now, Bytes: 7},
		{DatagramID: "dg-1", PlanGeneration: 7, Receiver: "delta", Status: forward.ReceiptDelivered, At: now, Bytes: 7},
	}
	report := New(func() time.Time { return now }).Reconcile(plan, "dg-1", receipts, members)
	if len(report.Gaps) != 0 || report.Delivered != 2 || report.CrossIngress != 0 || report.Missing != 0 {
		t.Fatalf("report=%#v gaps=%#v", report, report.Gaps)
	}
}

// Alias gap constants share the canonical classification value so tests
// written against either vocabulary observe the same kind.
func TestAgentS11CrossIngressGapKindAliases(t *testing.T) {
	for _, kind := range []GapKind{GapDeliveredByOtherIngress, GapDeliveredByPeer, GapOverlapDuplicate, GapOverlapSkipped, GapCrossIngressDuplicate, GapIngressOverlap} {
		if kind != GapCrossIngressDelivered {
			t.Fatalf("alias kind %q != canonical %q", kind, GapCrossIngressDelivered)
		}
	}
}

// A cross-ingress receipt built with a dedicated status spelling and no bool
// marker is still classified as peer delivery.
func TestAgentS11ReconcileCrossStatusSpelling(t *testing.T) {
	now := time.Unix(5200, 0).UTC()
	plan := s11MonitorPlan()
	receipts := []forward.Receipt{
		{DatagramID: "dg-1", PlanGeneration: 7, Receiver: "beta", Status: forward.ReceiptCrossIngress, DeliveredBy: "peer-1", At: now},
	}
	report := New(func() time.Time { return now }).Reconcile(plan, "dg-1", receipts, nil)
	var found bool
	for _, gap := range report.Gaps {
		if gap.Kind == GapCrossIngressDelivered && gap.Receiver == "beta" && gap.PeerIngress == "peer-1" {
			found = true
		}
	}
	if !found || report.CrossIngress != 1 {
		t.Fatalf("cross status not classified: gaps=%#v cross=%d", report.Gaps, report.CrossIngress)
	}
}
