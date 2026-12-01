package monitor

import (
	"net/netip"
	"sort"
	"time"

	"groupferry/filters"
	"groupferry/forward"
	"groupferry/listeners"
)

type GapKind string

const (
	GapMissingDelivery    GapKind = "missing-delivery"
	GapUnexpectedDelivery GapKind = "unexpected-delivery"
	GapFailedDelivery     GapKind = "failed-delivery"
	GapOrphanPlan         GapKind = "orphan-plan"
	GapStaleReceipt       GapKind = "stale-receipt"

	// GapCrossIngressDelivered marks a plan recipient whose delivery was
	// already produced by the other ingress during the switchover overlap
	// window. It is a distinguishable, benign evidence class: the receiver
	// did get the datagram, but not through this ingress, so it must never be
	// reported as GapMissingDelivery. The extra constants are vocabulary
	// aliases carrying the same canonical kind value.
	GapCrossIngressDelivered   GapKind = "cross-ingress-delivered"
	GapDeliveredByOtherIngress GapKind = GapCrossIngressDelivered
	GapDeliveredByPeer         GapKind = GapCrossIngressDelivered
	GapOverlapDuplicate        GapKind = GapCrossIngressDelivered
	GapOverlapSkipped          GapKind = GapCrossIngressDelivered
	GapCrossIngressDuplicate   GapKind = GapCrossIngressDelivered
	GapIngressOverlap          GapKind = GapCrossIngressDelivered
)

type Gap struct {
	Kind           GapKind
	Interface      string
	Group          netip.Addr
	Source         netip.Addr
	Receiver       string
	PlanGeneration uint64
	DatagramID     string
	ExpectedReason string
	Observed       string
	MemberReason   listeners.ChangeReason

	// Ingress is the entry point whose reconciliation produced this gap (the
	// ingress being reconciled).
	Ingress string
	// PeerIngress is the other ingress that already delivered the recipient,
	// populated for GapCrossIngressDelivered. OtherIngress and Peer are
	// vocabulary aliases carrying the same value.
	PeerIngress     string
	OtherIngress    string
	Peer            string
	PeerID          string
	PeerDeliveredAt time.Time
	// Producer identifies the upstream producer for the reconciled datagram.
	// ProducerID is the vocabulary alias.
	Producer   string
	ProducerID string
}

type Report struct {
	GeneratedAt time.Time
	Plan        filters.Plan
	Gaps        []Gap
	Delivered   int
	Expected    int
	// CrossIngress counts plan recipients satisfied by a peer ingress inside
	// the overlap window (the corresponding gaps use GapCrossIngressDelivered).
	CrossIngress int
	// Missing counts recipients with no current-plan receipt; it equals the
	// number of GapMissingDelivery gaps in the report.
	Missing int

	// Counter vocabulary aliases kept in sync with CrossIngress by the
	// reconciler, so callers written against overlap/dedup naming read the same
	// classification counts.
	CrossDelivered int
	PeerDelivered  int
	Suppressed     int
	Duplicates     int
}

type QueryRequester interface {
	RequestReconcile(interfaceName string, group netip.Addr, cause string) (any, bool, error)
}

func sortGaps(gaps []Gap) {
	sort.Slice(gaps, func(i, j int) bool {
		left, right := gaps[i], gaps[j]
		if left.Kind != right.Kind {
			return left.Kind < right.Kind
		}
		if left.Receiver != right.Receiver {
			return left.Receiver < right.Receiver
		}
		return left.DatagramID < right.DatagramID
	})
}

type ReceiptIndex map[string][]forward.Receipt
