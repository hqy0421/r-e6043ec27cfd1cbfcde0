package groupferry

// Compatibility re-exports for the S11 upstream-switchover overlap feature.
// The canonical implementation lives in package forward (guard, keys and
// receipts) and package monitor (classification); these aliases let callers
// and tests that use the root package vocabulary reference the same types,
// constants and constructors without a second import. All aliases share the
// underlying values, so identity and equality hold across packages.

import (
	"time"

	"groupferry/forward"
	"groupferry/monitor"
)

// Overlap guard vocabulary (canonical: forward.OverlapGuard).
type (
	OverlapGuard       = forward.OverlapGuard
	OverlapDeduper     = forward.OverlapDeduper
	OverlapDedup       = forward.OverlapDedup
	CrossIngressGuard  = forward.CrossIngressGuard
	CrossIngressDedup  = forward.CrossIngressDedup
	SwitchoverGuard    = forward.SwitchoverGuard
	SwitchoverDedup    = forward.SwitchoverDedup
	OverlapTracker     = forward.OverlapTracker
	IngressDedup       = forward.IngressDedup
	OverlapWindowGuard = forward.OverlapWindowGuard

	OverlapKey      = forward.OverlapKey
	OverlapDelivery = forward.OverlapDelivery
	OverlapConfig   = forward.OverlapConfig
	OverlapClock    = forward.Clock
	OverlapDatagram = forward.Datagram
	OverlapReceipt  = forward.Receipt
)

// Overlap window defaults.
const (
	DefaultOverlapWindow  = forward.DefaultOverlapWindow
	DefaultOverlapEntries = forward.DefaultOverlapEntries
)

// Receipt status vocabulary re-exports.
const (
	ReceiptDelivered               = forward.ReceiptDelivered
	ReceiptFailed                  = forward.ReceiptFailed
	ReceiptSkipped                 = forward.ReceiptSkipped
	ReceiptOverlapSuppressed       = forward.ReceiptOverlapSuppressed
	ReceiptOverlapSkip             = forward.ReceiptOverlapSkip
	ReceiptCrossIngress            = forward.ReceiptCrossIngress
	ReceiptCrossIngressDelivered   = forward.ReceiptCrossIngressDelivered
	ReceiptDeliveredByPeer         = forward.ReceiptDeliveredByPeer
	ReceiptDeliveredByOtherIngress = forward.ReceiptDeliveredByOtherIngress
	ReceiptOverlapDuplicate        = forward.ReceiptOverlapDuplicate
	ReceiptIngressDuplicate        = forward.ReceiptIngressDuplicate
)

// Reconciliation gap class vocabulary re-exports.
const (
	GapMissingDelivery         = monitor.GapMissingDelivery
	GapCrossIngressDelivered   = monitor.GapCrossIngressDelivered
	GapDeliveredByOtherIngress = monitor.GapDeliveredByOtherIngress
	GapDeliveredByPeer         = monitor.GapDeliveredByPeer
	GapOverlapDuplicate        = monitor.GapOverlapDuplicate
	GapOverlapSkipped          = monitor.GapOverlapSkipped
	GapCrossIngressDuplicate   = monitor.GapCrossIngressDuplicate
	GapIngressOverlap          = monitor.GapIngressOverlap
)

// Constructors re-exported at the root package. The variadic forms accept the
// same window/clock/config arguments as forward.NewOverlapGuard.
func NewOverlapGuard(args ...any) *forward.OverlapGuard { return forward.NewOverlapGuard(args...) }
func NewOverlapGuardWithClock(window time.Duration, clock func() time.Time) *forward.OverlapGuard {
	return forward.NewOverlapGuardWithClock(window, clock)
}
func NewOverlapGuardClock(window time.Duration, clock forward.Clock) *forward.OverlapGuard {
	return forward.NewOverlapGuardClock(window, clock)
}
func NewOverlapGuardFromConfig(cfg forward.OverlapConfig) *forward.OverlapGuard {
	return forward.NewOverlapGuardFromConfig(cfg)
}
func NewOverlapDeduper(args ...any) *forward.OverlapGuard { return forward.NewOverlapDeduper(args...) }
func NewOverlapDedup(args ...any) *forward.OverlapGuard   { return forward.NewOverlapDedup(args...) }
func NewCrossIngressGuard(args ...any) *forward.OverlapGuard {
	return forward.NewCrossIngressGuard(args...)
}
func NewCrossIngressDedup(args ...any) *forward.OverlapGuard {
	return forward.NewCrossIngressDedup(args...)
}
func NewSwitchoverGuard(args ...any) *forward.OverlapGuard {
	return forward.NewSwitchoverGuard(args...)
}
func NewSwitchoverDedup(args ...any) *forward.OverlapGuard {
	return forward.NewSwitchoverDedup(args...)
}
func NewOverlapTracker(args ...any) *forward.OverlapGuard { return forward.NewOverlapTracker(args...) }
func NewIngressDedup(args ...any) *forward.OverlapGuard   { return forward.NewIngressDedup(args...) }

// MakeOverlapKey re-exports the key constructor.
func MakeOverlapKey(producer, datagramID, receiver string) forward.OverlapKey {
	return forward.MakeOverlapKey(producer, datagramID, receiver)
}
