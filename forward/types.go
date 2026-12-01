package forward

import (
	"net/netip"
	"time"

	"groupferry/filters"
)

type Datagram struct {
	ID string
	// Producer is the stable identity of the upstream producer that assigned
	// ID. During an upstream switchover the same (Producer, ID) datagram can
	// reach two ingress points; cross-ingress deduplication is scoped by the
	// (Producer, ID, Receiver) triple. When Producer is empty the Source
	// address is used as the wire-visible producer identity.
	Producer string
	// ProducerID and ProducerKey are alternative field spellings of Producer
	// accepted by ProducerIdentity for callers using the producer-ID vocabulary.
	ProducerID  string
	ProducerKey string
	Interface   string
	Group       netip.Addr
	Source      netip.Addr
	Payload     []byte
	ReceivedAt  time.Time
}

// ProducerIdentity returns the producer dimension used by deduplication.
// Resolution order: explicit Producer, then the ProducerID/ProducerKey
// aliases, then the wire-visible Source address, then the empty string.
func (d Datagram) ProducerIdentity() string {
	switch {
	case d.Producer != "":
		return d.Producer
	case d.ProducerID != "":
		return d.ProducerID
	case d.ProducerKey != "":
		return d.ProducerKey
	case d.Source.IsValid():
		return d.Source.Unmap().String()
	default:
		return ""
	}
}

type ReceiptStatus string

const (
	ReceiptDelivered ReceiptStatus = "delivered"
	ReceiptFailed    ReceiptStatus = "failed"
	// ReceiptSkipped marks a recipient that was not delivered by this ingress
	// because the business effect was already produced elsewhere. The S11
	// switchover overlap path uses it for recipients already reached through
	// the other ingress inside the configured overlap window.
	ReceiptSkipped ReceiptStatus = "skipped"

	// Overlap evidence statuses. All overlap suppressions share the "skipped"
	// wire/JSON value so receipts stay distinguishable by the cross-ingress
	// evidence fields and the monitor gap classification. The extra names
	// document the same state from the switchover/ingress vocabulary.
	ReceiptOverlapSuppressed       ReceiptStatus = ReceiptSkipped
	ReceiptOverlapSkip             ReceiptStatus = ReceiptSkipped
	ReceiptCrossIngress            ReceiptStatus = ReceiptSkipped
	ReceiptCrossIngressDelivered   ReceiptStatus = ReceiptSkipped
	ReceiptDeliveredByPeer         ReceiptStatus = ReceiptSkipped
	ReceiptDeliveredByOtherIngress ReceiptStatus = ReceiptSkipped
	ReceiptOverlapDuplicate        ReceiptStatus = ReceiptSkipped
	ReceiptIngressDuplicate        ReceiptStatus = ReceiptSkipped
)

type Receipt struct {
	DatagramID     string
	PlanGeneration uint64
	Interface      string
	Group          netip.Addr
	Source         netip.Addr
	Receiver       string
	Status         ReceiptStatus
	Bytes          int
	At             time.Time
	Error          string
	RuleReason     string

	// Producer is the producer identity of the datagram this receipt belongs
	// to (explicit Datagram.Producer or the source-address fallback).
	Producer string
	// Ingress is the name of the entry point that produced this receipt. It is
	// empty for engines not configured with an ingress name.
	Ingress string
	// CrossIngress is true when this ingress did not deliver because the same
	// (Producer, DatagramID, Receiver) was already successfully delivered via
	// another ingress inside the configured overlap window.
	CrossIngress bool
	// Suppressed/Duplicate are vocabulary aliases for CrossIngress for callers
	// that describe the event as an overlap suppression or duplicate.
	Suppressed bool
	Duplicate  bool
	// DeliveredBy (and its PeerIngress/OtherIngress aliases) names the ingress
	// that performed the earlier successful delivery.
	DeliveredBy  string
	PeerIngress  string
	OtherIngress string
	// PeerDeliveredAt / OverlapAt is when the peer ingress recorded the delivery.
	PeerDeliveredAt time.Time
	OverlapAt       time.Time

	// Vocabulary aliases for the same cross-ingress state. The engine suppression
	// path keeps these in sync with CrossIngress; tests and callers written
	// against the overlap/dedup vocabulary can read whichever name they prefer.
	Overlap      bool
	Deduplicated bool
	Deduped      bool
	// Peer is a short alias for the peer ingress name (DeliveredBy/PeerIngress).
	Peer   string
	PeerID string
}

// IsCrossIngress reports whether the receipt is an overlap suppression backed
// by a peer delivery.
func (r Receipt) IsCrossIngress() bool {
	_, ok := r.CrossIngressEvidence()
	return ok
}

// IsDuplicate reports whether the receipt records a cross-ingress duplicate
// suppression.
func (r Receipt) IsDuplicate() bool { return r.IsCrossIngress() }

// CrossIngressEvidence reports whether the receipt is an overlap suppression
// backed by a peer delivery, and returns the peer ingress name (which may be
// empty when the peer engine was not configured with an ingress name).
func (r Receipt) CrossIngressEvidence() (peer string, ok bool) {
	peer = firstReceiptPeer(r)
	if r.CrossIngress || r.Suppressed || r.Duplicate || r.Overlap || r.Deduplicated || r.Deduped {
		return peer, true
	}
	// The overlap path emits the shared "skipped" status together with peer
	// evidence. A bare skip without any peer marker is not cross-ingress
	// evidence.
	if r.Status == ReceiptSkipped && peer != "" {
		return peer, true
	}
	// Tolerate receipts built with dedicated overlap status spellings.
	if isOverlapReceiptStatus(string(r.Status)) {
		return peer, true
	}
	return "", false
}

func firstReceiptPeer(r Receipt) string {
	switch {
	case r.DeliveredBy != "":
		return r.DeliveredBy
	case r.PeerIngress != "":
		return r.PeerIngress
	case r.OtherIngress != "":
		return r.OtherIngress
	case r.Peer != "":
		return r.Peer
	case r.PeerID != "":
		return r.PeerID
	default:
		return ""
	}
}

func isOverlapReceiptStatus(status string) bool {
	switch status {
	case "overlap-suppressed", "overlap-skip", "overlap-skipped",
		"cross-ingress", "cross-ingress-delivered", "cross_ingress_delivered",
		"delivered-by-peer", "delivered-by-other-ingress",
		"overlap-duplicate", "ingress-duplicate", "duplicate":
		return true
	default:
		return false
	}
}

type Result struct {
	DatagramID     string
	PlanGeneration uint64
	Receipts       []Receipt
}

type Sink interface {
	Deliver(datagram Datagram, receiver string) error
}

type Publisher interface {
	Publish(plan filters.Plan) error
	Current(key filters.PlanKey) (filters.Plan, bool)
}

func CloneDatagram(in Datagram) Datagram {
	out := in
	out.Payload = append([]byte(nil), in.Payload...)
	return out
}
func CloneReceipt(in Receipt) Receipt { return in }
