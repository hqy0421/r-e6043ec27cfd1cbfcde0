package groupferry

import (
	"context"
	"net/netip"
	"testing"
	"time"

	"groupferry/control"
	"groupferry/filters"
	"groupferry/forward"
	"groupferry/monitor"
	"groupferry/queries"
)

func agentS11ApplyInclude(t *testing.T, svc *Service, clock *queries.ManualClock, receiver string, group, source netip.Addr) {
	t.Helper()
	now := clock.Now()
	_, err := svc.ApplyControl(control.Message{
		Header:  control.Header{Version: control.Version2, Interface: "lab0", Receiver: receiver, Sequence: 1, Generation: 1, SentAt: now},
		Records: []control.Record{{Type: control.RecordInclude, Group: group, Sources: []netip.Addr{source}, Lease: time.Minute}},
	})
	if err != nil {
		t.Fatalf("apply control for %s: %v", receiver, err)
	}
}

// Two Services act as the two ingress points during switchover: each has its
// own authoritative membership and plan recipients, but they share one overlap
// guard. The shared sink lets us verify the real receiver matrix.
func TestAgentS11TwoIngressServicesOverlap(t *testing.T) {
	now := time.Unix(1700000000, 0).UTC()
	clock := queries.NewManualClock(now)
	guard := forward.NewOverlapGuardWithClock(5*time.Second, clock.Now)
	sink := forward.NewMemorySink()
	group := netip.MustParseAddr("239.35.0.20")
	source := netip.MustParseAddr("192.0.2.20")

	svcOld, err := New(ServiceConfig{Clock: clock, Query: queries.DefaultConfig(), Sink: sink, Overlap: guard, Ingress: "entry-old"})
	if err != nil {
		t.Fatal(err)
	}
	svcNew, err := New(ServiceConfig{Clock: clock, Query: queries.DefaultConfig(), Sink: sink, Overlap: guard, Ingress: "entry-new"})
	if err != nil {
		t.Fatal(err)
	}
	if svcOld.Overlap != guard || svcNew.Overlap != guard {
		t.Fatal("services did not share the overlap guard")
	}
	agentS11ApplyInclude(t, svcOld, clock, "alpha", group, source)
	agentS11ApplyInclude(t, svcOld, clock, "beta", group, source)
	agentS11ApplyInclude(t, svcNew, clock, "beta", group, source)
	agentS11ApplyInclude(t, svcNew, clock, "gamma", group, source)

	planOld, err := svcOld.PublishPlan("lab0", group, source)
	if err != nil {
		t.Fatal(err)
	}
	planNew, err := svcNew.PublishPlan("lab0", group, source)
	if err != nil {
		t.Fatal(err)
	}
	if got := agentS11ReceiverSet(planOld); len(got) != 2 || !got["alpha"] || !got["beta"] {
		t.Fatalf("old plan recipients=%v", got)
	}
	if got := agentS11ReceiverSet(planNew); len(got) != 2 || !got["beta"] || !got["gamma"] {
		t.Fatalf("new plan recipients=%v", got)
	}

	datagram := forward.Datagram{Producer: "producer-1", ID: "msg-1", Interface: "lab0", Group: group, Source: source, Payload: []byte("switchover")}

	resultOld, reportOld, err := svcOld.Send(datagram)
	if err != nil {
		t.Fatalf("old send: %v", err)
	}
	if len(reportOld.Gaps) != 0 || reportOld.Delivered != 2 {
		t.Fatalf("old report should be clean: %#v gaps=%#v", reportOld, reportOld.Gaps)
	}
	if len(resultOld.Receipts) != 2 {
		t.Fatalf("old receipts=%d", len(resultOld.Receipts))
	}

	clock.Advance(2 * time.Second) // inside the configured overlap window
	resultNew, reportNew, err := svcNew.Send(datagram)
	if err != nil {
		t.Fatalf("new send: %v", err)
	}

	// Receiver-side truth across both ingress plans.
	if got := len(sink.Messages("alpha")); got != 1 {
		t.Fatalf("alpha packets=%d want 1", got)
	}
	if got := len(sink.Messages("beta")); got != 1 {
		t.Fatalf("common beta packets=%d want exactly 1", got)
	}
	if got := len(sink.Messages("gamma")); got != 1 {
		t.Fatalf("new-only gamma packets=%d want 1", got)
	}

	// New ingress reconciliation: beta is peer-delivered (distinct class),
	// gamma is locally delivered; nothing is missing.
	if reportNew.CrossIngress != 1 || reportNew.Missing != 0 || reportNew.Delivered != 1 {
		t.Fatalf("new counters cross=%d missing=%d delivered=%d", reportNew.CrossIngress, reportNew.Missing, reportNew.Delivered)
	}
	if len(reportNew.Gaps) != 1 {
		t.Fatalf("new gaps=%#v", reportNew.Gaps)
	}
	gap := reportNew.Gaps[0]
	if gap.Kind != monitor.GapCrossIngressDelivered || gap.Receiver != "beta" || gap.PeerIngress != "entry-old" || gap.Ingress != "entry-new" {
		t.Fatalf("cross gap wrong: %#v", gap)
	}
	byReceiver := map[string]forward.Receipt{}
	for _, receipt := range resultNew.Receipts {
		byReceiver[receipt.Receiver] = receipt
	}
	betaReceipt := byReceiver["beta"]
	if betaReceipt.Status != forward.ReceiptSkipped || !betaReceipt.CrossIngress || betaReceipt.DeliveredBy != "entry-old" || betaReceipt.Ingress != "entry-new" {
		t.Fatalf("beta receipt wrong: %#v", betaReceipt)
	}
	if gammaReceipt := byReceiver["gamma"]; gammaReceipt.Status != forward.ReceiptDelivered {
		t.Fatalf("gamma receipt wrong: %#v", gammaReceipt)
	}
	// Both reconciliations are retained in the bounded ledger.
	if len(svcOld.Ledger.Reports()) != 1 || len(svcNew.Ledger.Reports()) != 1 {
		t.Fatal("ledger did not retain one report per ingress")
	}
}

// Same ID from another producer through the same shared guard is independent
// even when it crosses the two services.
func TestAgentS11TwoIngressServicesProducerIsolation(t *testing.T) {
	clock := queries.NewManualClock(time.Unix(1700000100, 0).UTC())
	guard := forward.NewOverlapGuardWithClock(10*time.Second, clock.Now)
	sink := forward.NewMemorySink()
	group := netip.MustParseAddr("239.35.0.21")
	source := netip.MustParseAddr("192.0.2.21")
	svcA, _ := New(ServiceConfig{Clock: clock, Query: queries.DefaultConfig(), Sink: sink, Overlap: guard, Ingress: "a"})
	svcB, _ := New(ServiceConfig{Clock: clock, Query: queries.DefaultConfig(), Sink: sink, Overlap: guard, Ingress: "b"})
	agentS11ApplyInclude(t, svcA, clock, "beta", group, source)
	agentS11ApplyInclude(t, svcB, clock, "beta", group, source)
	_, _ = svcA.PublishPlan("lab0", group, source)
	_, _ = svcB.PublishPlan("lab0", group, source)

	base := forward.Datagram{ID: "same-id", Interface: "lab0", Group: group, Source: source, Payload: []byte("x")}
	d1 := base
	d1.Producer = "producer-p"
	if _, _, err := svcA.Send(d1); err != nil {
		t.Fatal(err)
	}
	d2 := base
	d2.Producer = "producer-q" // same datagram ID, different producer
	if _, _, err := svcB.Send(d2); err != nil {
		t.Fatal(err)
	}
	if got := len(sink.Messages("beta")); got != 2 {
		t.Fatalf("beta packets=%d want 2 (one per producer)", got)
	}
}

// ServiceConfig vocabulary aliases wire the same guard and ingress identity.
func TestAgentS11ServiceConfigOverlapAliases(t *testing.T) {
	clock := queries.NewManualClock(time.Unix(1700000200, 0).UTC())
	guard := forward.NewOverlapGuard(5 * time.Second)
	svc, err := New(ServiceConfig{
		Clock: clock, Query: queries.DefaultConfig(), Sink: forward.NewMemorySink(),
		OverlapDedup: guard, IngressID: "alias-entry", DedupWindow: time.Second,
	})
	if err != nil {
		t.Fatal(err)
	}
	if svc.Overlap != guard {
		t.Fatal("OverlapDedup alias not wired")
	}
	if svc.Ingress != "alias-entry" || svc.Forward.IngressName() != "alias-entry" {
		t.Fatalf("ingress=%q engine=%q", svc.Ingress, svc.Forward.IngressName())
	}
}

// Real loopback UDP data entries for two servers in one process share the guard;
// the second data socket's reply carries the distinct cross-ingress gap.
func TestAgentS11DualUDPIngressOverlap(t *testing.T) {
	clock := queries.NewManualClock(time.Unix(1700000300, 0).UTC())
	guard := forward.NewOverlapGuardWithClock(10*time.Second, clock.Now)
	sink := forward.NewMemorySink()
	group := netip.MustParseAddr("239.40.0.7")
	source := netip.MustParseAddr("192.0.2.77")

	svcOld, err := New(ServiceConfig{Clock: clock, Query: queries.DefaultConfig(), Sink: sink, Overlap: guard, Ingress: "udp-old"})
	if err != nil {
		t.Fatal(err)
	}
	svcNew, err := New(ServiceConfig{Clock: clock, Query: queries.DefaultConfig(), Sink: sink, Overlap: guard, Ingress: "udp-new"})
	if err != nil {
		t.Fatal(err)
	}
	agentS11ApplyInclude(t, svcOld, clock, "alpha", group, source)
	agentS11ApplyInclude(t, svcOld, clock, "beta", group, source)
	agentS11ApplyInclude(t, svcNew, clock, "beta", group, source)
	agentS11ApplyInclude(t, svcNew, clock, "gamma", group, source)

	srvOld, err := NewServer(svcOld, ServerConfig{ControlAddress: "127.0.0.1:0", DataAddress: "127.0.0.1:0", ReadBuffer: 65535})
	if err != nil {
		t.Fatal(err)
	}
	srvNew, err := NewServer(svcNew, ServerConfig{ControlAddress: "127.0.0.1:0", DataAddress: "127.0.0.1:0", ReadBuffer: 65535})
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	if err := srvOld.Listen(ctx); err != nil {
		t.Fatal(err)
	}
	if err := srvNew.Listen(ctx); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = srvOld.Close() })
	t.Cleanup(func() { _ = srvNew.Close() })
	readyCtx, readyCancel := context.WithTimeout(context.Background(), time.Second)
	defer readyCancel()
	if err := srvOld.WaitReady(readyCtx); err != nil {
		t.Fatal(err)
	}
	if err := srvNew.WaitReady(readyCtx); err != nil {
		t.Fatal(err)
	}
	_, dataOld := srvOld.Addresses()
	_, dataNew := srvNew.Addresses()

	frame, err := forward.EncodeDatagram(forward.Datagram{
		ID: "udp-d1", Interface: "lab0", Group: group, Source: source, Payload: []byte("udp-payload"),
	})
	if err != nil {
		t.Fatal(err)
	}
	replyOld := udpExchange(t, dataOld, frame)
	if replyOld["error"] != "" {
		t.Fatalf("old data reply=%v", replyOld)
	}
	clock.Advance(2 * time.Second)
	replyNew := udpExchange(t, dataNew, frame)
	if replyNew["error"] != "" {
		t.Fatalf("new data reply=%v", replyNew)
	}
	if got := len(sink.Messages("alpha")); got != 1 {
		t.Fatalf("UDP alpha packets=%d want 1", got)
	}
	if got := len(sink.Messages("beta")); got != 1 {
		t.Fatalf("UDP common beta packets=%d want exactly 1", got)
	}
	if got := len(sink.Messages("gamma")); got != 1 {
		t.Fatalf("UDP gamma packets=%d want 1", got)
	}
	gaps, ok := replyNew["gaps"].([]any)
	if !ok || len(gaps) != 1 {
		t.Fatalf("new reply gaps=%#v", replyNew["gaps"])
	}
	gap, ok := gaps[0].(map[string]any)
	if !ok {
		t.Fatalf("gap JSON shape=%T", gaps[0])
	}
	if gap["Kind"] != string(monitor.GapCrossIngressDelivered) || gap["Receiver"] != "beta" || gap["PeerIngress"] != "udp-old" {
		t.Fatalf("UDP cross gap JSON=%v", gap)
	}
	if replyNew["cross_ingress"] != float64(1) || replyNew["missing"] != float64(0) {
		t.Fatalf("UDP counters cross=%v missing=%v", replyNew["cross_ingress"], replyNew["missing"])
	}
}

func agentS11ReceiverSet(plan filters.Plan) map[string]bool {
	out := make(map[string]bool, len(plan.Recipients))
	for _, recipient := range plan.Recipients {
		out[recipient.Key.Receiver] = true
	}
	return out
}
