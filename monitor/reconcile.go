package monitor

import (
	"fmt"
	"time"

	"groupferry/filters"
	"groupferry/forward"
	"groupferry/listeners"
)

type Reconciler struct {
	clock func() time.Time
}

func New(clock func() time.Time) *Reconciler {
	if clock == nil {
		clock = func() time.Time { return time.Now().UTC() }
	}
	return &Reconciler{clock: clock}
}

// NewReconciler and NewMonitor are vocabulary aliases for New.
func NewReconciler(clock func() time.Time) *Reconciler { return New(clock) }

func NewMonitor(clock func() time.Time) *Reconciler { return New(clock) }

// ReconcileReport is a vocabulary alias for Reconcile.
func (r *Reconciler) ReconcileReport(plan filters.Plan, datagramID string, receipts []forward.Receipt, members []listeners.Member) Report {
	return r.Reconcile(plan, datagramID, receipts, members)
}

// Reconcile compares immutable plan intent with generation-bound receipts.
// Filtered receivers are deliberately absent from Expected; their verdicts are
// still available through filters.Engine.Explain and are not mislabeled as loss.
func (r *Reconciler) Reconcile(plan filters.Plan, datagramID string, receipts []forward.Receipt, members []listeners.Member) Report {
	report := Report{GeneratedAt: r.clock(), Plan: filters.ClonePlan(plan), Expected: len(plan.Recipients)}
	memberByReceiver := make(map[string]listeners.Member)
	for _, member := range members {
		if member.Key.Interface == plan.Key.Interface && member.Key.Group == plan.Key.Group {
			memberByReceiver[member.Key.Receiver] = member
		}
	}
	receiptByReceiver := make(map[string]forward.Receipt)
	for _, receipt := range receipts {
		if receipt.DatagramID != datagramID {
			continue
		}
		if receipt.PlanGeneration != plan.Generation {
			report.Gaps = append(report.Gaps, Gap{Kind: GapStaleReceipt, Interface: plan.Key.Interface, Group: plan.Key.Group, Source: plan.Key.Source, Receiver: receipt.Receiver, PlanGeneration: receipt.PlanGeneration, DatagramID: datagramID, Observed: fmt.Sprintf("receipt belongs to plan %d", receipt.PlanGeneration)})
			continue
		}
		receiptByReceiver[receipt.Receiver] = receipt
	}
	expected := make(map[string]filters.Recipient, len(plan.Recipients))
	for _, recipient := range plan.Recipients {
		expected[recipient.Key.Receiver] = recipient
		receipt, exists := receiptByReceiver[recipient.Key.Receiver]
		member := memberByReceiver[recipient.Key.Receiver]
		if !exists {
			report.Missing++
			report.Gaps = append(report.Gaps, Gap{Kind: GapMissingDelivery, Interface: plan.Key.Interface, Group: plan.Key.Group, Source: plan.Key.Source, Receiver: recipient.Key.Receiver, PlanGeneration: plan.Generation, DatagramID: datagramID, ExpectedReason: recipient.Verdict.Reason, Observed: "no receipt", MemberReason: member.Reason})
			continue
		}
		if peer, cross := receipt.CrossIngressEvidence(); cross {
			// The recipient is in this ingress's plan but the same
			// (producer, datagram ID, receiver) was already successfully
			// delivered by the other ingress within the overlap window. This is
			// neither a local delivery nor a miss: record the distinct
			// cross-ingress evidence so reconciliation can tell peer delivery
			// apart from this ingress's missing delivery.
			report.CrossIngress++
			report.CrossDelivered++
			report.PeerDelivered++
			report.Suppressed++
			report.Duplicates++
			observed := fmt.Sprintf("already delivered by ingress %q within overlap window", peer)
			peerAt := receipt.PeerDeliveredAt
			if peerAt.IsZero() {
				peerAt = receipt.OverlapAt
			}
			if !peerAt.IsZero() {
				observed = fmt.Sprintf("already delivered by ingress %q at %s", peer, peerAt.UTC().Format(time.RFC3339Nano))
			}
			gap := Gap{
				Kind: GapCrossIngressDelivered, Interface: plan.Key.Interface, Group: plan.Key.Group, Source: plan.Key.Source,
				Receiver: recipient.Key.Receiver, PlanGeneration: plan.Generation, DatagramID: datagramID,
				ExpectedReason: recipient.Verdict.Reason, Observed: observed, MemberReason: member.Reason,
				Ingress: receipt.Ingress, PeerIngress: peer, OtherIngress: peer, Peer: peer, PeerID: peer,
				PeerDeliveredAt: peerAt, Producer: receipt.Producer, ProducerID: receipt.Producer,
			}
			report.Gaps = append(report.Gaps, gap)
			continue
		}
		if receipt.Status == forward.ReceiptDelivered {
			report.Delivered++
		} else if receipt.Status == forward.ReceiptSkipped {
			// A bare skip without cross-ingress evidence is still a non-delivery
			// for this ingress; classify it as a failed/skipped delivery gap
			// rather than silently counting it as delivered.
			report.Gaps = append(report.Gaps, Gap{Kind: GapFailedDelivery, Interface: plan.Key.Interface, Group: plan.Key.Group, Source: plan.Key.Source, Receiver: recipient.Key.Receiver, PlanGeneration: plan.Generation, DatagramID: datagramID, ExpectedReason: recipient.Verdict.Reason, Observed: "skipped without cross-ingress evidence", MemberReason: member.Reason, Ingress: receipt.Ingress, Producer: receipt.Producer})
		} else {
			report.Gaps = append(report.Gaps, Gap{Kind: GapFailedDelivery, Interface: plan.Key.Interface, Group: plan.Key.Group, Source: plan.Key.Source, Receiver: recipient.Key.Receiver, PlanGeneration: plan.Generation, DatagramID: datagramID, ExpectedReason: recipient.Verdict.Reason, Observed: receipt.Error, MemberReason: member.Reason, Ingress: receipt.Ingress, Producer: receipt.Producer})
		}
	}
	for receiver, receipt := range receiptByReceiver {
		if _, ok := expected[receiver]; ok {
			continue
		}
		report.Gaps = append(report.Gaps, Gap{Kind: GapUnexpectedDelivery, Interface: plan.Key.Interface, Group: plan.Key.Group, Source: plan.Key.Source, Receiver: receiver, PlanGeneration: plan.Generation, DatagramID: datagramID, Observed: string(receipt.Status)})
	}
	if len(plan.Recipients) > 0 && len(memberByReceiver) == 0 {
		report.Gaps = append(report.Gaps, Gap{Kind: GapOrphanPlan, Interface: plan.Key.Interface, Group: plan.Key.Group, Source: plan.Key.Source, PlanGeneration: plan.Generation, DatagramID: datagramID, Observed: "plan has recipients but authoritative membership is empty"})
	}
	sortGaps(report.Gaps)
	return report
}
