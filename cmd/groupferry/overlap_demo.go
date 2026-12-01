package main

import (
	"encoding/json"
	"flag"
	"fmt"
	"net/netip"
	"time"

	groupferry "groupferry"
	"groupferry/control"
	"groupferry/forward"
	"groupferry/queries"
)

// overlapDemo runs the S11 upstream-switchover scenario in-process with two
// Service instances acting as the two ingress points, one shared overlap
// guard and one shared memory sink. It prints the receiver delivery matrix and
// the two reconciliation reports so the once-only/common vs second-only
// semantics are directly observable.
func overlapDemo(args []string) error {
	flags := flag.NewFlagSet("overlap-demo", flag.ContinueOnError)
	asJSON := flags.Bool("json", false, "emit JSON")
	window := flags.Duration("window", 10*time.Second, "overlap window")
	advance := flags.Duration("advance", 2*time.Second, "delay between the two ingress passes")
	if err := flags.Parse(args); err != nil {
		return err
	}
	if *advance > *window {
		return fmt.Errorf("advance %s must not exceed window %s", *advance, *window)
	}

	now := time.Date(2026, 12, 2, 9, 0, 0, 0, time.UTC)
	clock := queries.NewManualClock(now)
	guard := forward.NewOverlapGuardWithClock(*window, clock.Now)
	sink := forward.NewMemorySink()
	group := netip.MustParseAddr("239.35.0.31")
	source := netip.MustParseAddr("192.0.2.31")

	svcOld, err := groupferry.New(groupferry.ServiceConfig{
		Clock: clock, Query: queries.DefaultConfig(), Sink: sink,
		Overlap: guard, Ingress: "entry-old",
	})
	if err != nil {
		return err
	}
	svcNew, err := groupferry.New(groupferry.ServiceConfig{
		Clock: clock, Query: queries.DefaultConfig(), Sink: sink,
		Overlap: guard, Ingress: "entry-new",
	})
	if err != nil {
		return err
	}

	apply := func(svc *groupferry.Service, receiver string, sequence int) error {
		_, err := svc.ApplyControl(control.Message{
			Header: control.Header{
				Version: control.Version2, Interface: "lab0", Receiver: receiver,
				Sequence: uint64(sequence), Generation: 1, SentAt: clock.Now(),
			},
			Records: []control.Record{{
				Type: control.RecordInclude, Group: group, Sources: []netip.Addr{source}, Lease: time.Minute,
			}},
		})
		return err
	}
	// Old ingress plan: alpha + beta. New ingress plan: beta + gamma.
	if err := apply(svcOld, "alpha", 1); err != nil {
		return err
	}
	if err := apply(svcOld, "beta", 2); err != nil {
		return err
	}
	if err := apply(svcNew, "beta", 1); err != nil {
		return err
	}
	if err := apply(svcNew, "gamma", 2); err != nil {
		return err
	}
	planOld, err := svcOld.PublishPlan("lab0", group, source)
	if err != nil {
		return err
	}
	planNew, err := svcNew.PublishPlan("lab0", group, source)
	if err != nil {
		return err
	}

	datagram := forward.Datagram{
		Producer: "producer-demo", ID: "switch-1", Interface: "lab0",
		Group: group, Source: source, Payload: []byte("during-switchover"), ReceivedAt: clock.Now(),
	}
	resultOld, reportOld, err := svcOld.Send(datagram)
	if err != nil {
		return err
	}
	clock.Advance(*advance)
	resultNew, reportNew, err := svcNew.Send(datagram)
	if err != nil {
		return err
	}

	matrix := map[string]int{
		"alpha": len(sink.Messages("alpha")),
		"beta":  len(sink.Messages("beta")),
		"gamma": len(sink.Messages("gamma")),
	}
	payload := map[string]any{
		"scenario": "s11-upstream-switchover-overlap",
		"window":   window.String(), "advance": advance.String(),
		"producer": datagram.ProducerIdentity(), "datagram_id": datagram.ID,
		"plans": map[string]any{
			"entry-old": map[string]any{"generation": planOld.Generation, "recipients": []string{"alpha", "beta"}},
			"entry-new": map[string]any{"generation": planNew.Generation, "recipients": []string{"beta", "gamma"}},
		},
		"receiver_packets": matrix,
		"entry-old":        map[string]any{"result": resultOld, "report": reportOld},
		"entry-new":        map[string]any{"result": resultNew, "report": reportNew},
		"guard_entries":    guard.Len(),
	}
	if *asJSON {
		encoded, err := json.MarshalIndent(payload, "", "  ")
		if err != nil {
			return err
		}
		fmt.Println(string(encoded))
		return nil
	}
	fmt.Printf("S11 overlap demo (window=%s, advance=%s)\n", *window, *advance)
	fmt.Printf("receiver packets: alpha=%d beta=%d gamma=%d (beta is the common recipient; want 1/1/1)\n",
		matrix["alpha"], matrix["beta"], matrix["gamma"])
	fmt.Printf("entry-old: delivered=%d cross_ingress=%d missing=%d gaps=%d\n",
		reportOld.Delivered, reportOld.CrossIngress, reportOld.Missing, len(reportOld.Gaps))
	fmt.Printf("entry-new: delivered=%d cross_ingress=%d missing=%d gaps=%d\n",
		reportNew.Delivered, reportNew.CrossIngress, reportNew.Missing, len(reportNew.Gaps))
	for _, gap := range reportNew.Gaps {
		fmt.Printf("  gap kind=%s receiver=%s ingress=%s peer=%s producer=%s\n",
			gap.Kind, gap.Receiver, gap.Ingress, gap.PeerIngress, gap.Producer)
	}
	if matrix["alpha"] != 1 || matrix["beta"] != 1 || matrix["gamma"] != 1 {
		return fmt.Errorf("unexpected receiver matrix %v", matrix)
	}
	if reportNew.CrossIngress != 1 || reportNew.Missing != 0 || reportNew.Delivered != 1 {
		return fmt.Errorf("unexpected new-ingress counters cross=%d missing=%d delivered=%d",
			reportNew.CrossIngress, reportNew.Missing, reportNew.Delivered)
	}
	fmt.Println("OK: common beta delivered exactly once; new-only gamma delivered; reconciliation separated cross-ingress from missing.")
	return nil
}
