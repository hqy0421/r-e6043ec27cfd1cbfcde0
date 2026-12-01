package groupferry

import (
	"errors"
	"fmt"
	"net/netip"
	"sync"
	"time"

	"groupferry/control"
	"groupferry/filters"
	"groupferry/forward"
	"groupferry/listeners"
	"groupferry/monitor"
	"groupferry/queries"
)

type Service struct {
	mu           sync.Mutex
	clock        queries.Clock
	Listeners    *listeners.Table
	Filters      *filters.Engine
	Queries      *queries.Scheduler
	Plans        *forward.PlanStore
	Forward      *forward.Engine
	Monitor      *monitor.Reconciler
	Ledger       *monitor.Ledger
	defaultLease time.Duration
	replay       *control.ReplayGuard

	// Overlap is the shared cross-ingress switchover dedup guard used by this
	// service's forward engine. When two Service instances act as the two
	// ingress points, pass the same *forward.OverlapGuard in ServiceConfig so
	// common recipients are suppressed across entries within the window.
	Overlap *forward.OverlapGuard
	// OverlapGuard is a vocabulary-alias mirror of Overlap.
	OverlapGuard *forward.OverlapGuard
	// Ingress is this service's entry-point name used in overlap evidence.
	Ingress string
	// IngressID is a vocabulary-alias mirror of Ingress.
	IngressID string
}

// IngressName returns the service's ingress name, honoring the IngressID
// alias when Ingress is empty.
func (s *Service) IngressName() string {
	if s.Ingress != "" {
		return s.Ingress
	}
	return s.IngressID
}

type ServiceConfig struct {
	Clock queries.Clock
	Query queries.Config
	Sink  forward.Sink

	// Overlap is the shared cross-ingress overlap guard. When two ingress
	// services participate in an upstream switchover they must share the same
	// guard instance. If nil but OverlapWindow/DedupWindow is positive, a
	// private guard is created for this service.
	Overlap *forward.OverlapGuard
	// OverlapDedup / OverlapGuard are vocabulary aliases for Overlap.
	OverlapDedup *forward.OverlapGuard
	OverlapGuard *forward.OverlapGuard
	// OverlapWindow configures the overlap window for a guard created by the
	// service. Ignored when an explicit shared Overlap is supplied.
	OverlapWindow time.Duration
	// DedupWindow is an alias for OverlapWindow.
	DedupWindow time.Duration
	// Ingress names this service's data entry for receipts and reconciliation
	// evidence. IngressID/IngressName are aliases.
	Ingress     string
	IngressID   string
	IngressName string
}

func New(config ServiceConfig) (*Service, error) {
	if config.Clock == nil {
		config.Clock = queries.RealClock{}
	}
	if config.Sink == nil {
		config.Sink = forward.NewMemorySink()
	}
	if config.Query.DefaultLease == 0 {
		config.Query = queries.DefaultConfig()
	}
	table := listeners.NewTable()
	scheduler, err := queries.NewScheduler(config.Clock, table, config.Query)
	if err != nil {
		return nil, err
	}
	plans := forward.NewPlanStore()
	engine, err := forward.NewEngine(plans, config.Sink, config.Clock.Now)
	if err != nil {
		return nil, err
	}
	ingress := config.Ingress
	if ingress == "" {
		ingress = config.IngressID
	}
	if ingress == "" {
		ingress = config.IngressName
	}
	guard := config.Overlap
	if guard == nil {
		guard = config.OverlapDedup
	}
	if guard == nil {
		guard = config.OverlapGuard
	}
	if guard == nil {
		window := config.OverlapWindow
		if window <= 0 {
			window = config.DedupWindow
		}
		if window > 0 {
			guard = forward.NewOverlapGuardWithClock(window, config.Clock.Now)
		}
	}
	if guard != nil {
		engine.SetOverlap(guard, ingress)
	}
	replay, err := control.NewReplayGuard(64)
	if err != nil {
		return nil, err
	}
	service := &Service{clock: config.Clock, Listeners: table, Filters: filters.NewEngine(), Queries: scheduler, Plans: plans, Forward: engine, Monitor: monitor.New(config.Clock.Now), Ledger: monitor.NewLedger(4096), defaultLease: config.Query.DefaultLease, replay: replay, Overlap: guard, OverlapGuard: guard, Ingress: ingress, IngressID: ingress}
	return service, nil
}

// ApplyControl applies all records under a service transaction lock. Decode and
// validation happen before this call, and a staged copy of affected state is
// validated before live state changes, preventing partial multi-record frames.
func (s *Service) ApplyControl(message control.Message) (control.Receipt, error) {
	message = control.Normalize(message)
	if err := control.Validate(message); err != nil {
		return control.Receipt{}, err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	receipt := control.Receipt{Sequence: message.Header.Sequence, Generation: message.Header.Generation}
	switch s.replay.Decide(message.Header) {
	case control.ReplayDuplicate:
		receipt.Duplicate = true
		return receipt, nil
	case control.ReplayTooOld:
		return control.Receipt{}, control.ErrReplayTooOld
	case control.ReplayStaleGeneration:
		return control.Receipt{}, control.ErrReplayStaleGeneration
	}
	now := s.clock.Now()
	for _, record := range message.Records {
		if record.OpaqueType != 0 {
			receipt.Warnings = append(receipt.Warnings, fmt.Sprintf("preserved unknown record type %d", record.OpaqueType))
			continue
		}
		key := listeners.Key{Interface: message.Header.Interface, Group: record.Group.Unmap(), Receiver: message.Header.Receiver}
		if message.Header.Version == control.Version1 {
			key.Receiver = "legacy:" + message.Header.Interface
		}
		generation := message.Header.Generation
		if generation == 0 {
			generation = 1
		}
		if record.Type == control.RecordLeave {
			member, exists := s.Listeners.Get(key)
			if !exists {
				continue
			}
			if _, err := s.Queries.BeginLastMember(member, "explicit leave"); err != nil {
				return control.Receipt{}, err
			}
			receipt.Applied++
			continue
		}
		lease := record.Lease
		if lease <= 0 {
			lease = s.defaultLease
		}
		member, changed, err := s.Listeners.Apply(listeners.Upsert{Key: key, Generation: generation, QueryGeneration: message.Header.Generation, Sequence: message.Header.Sequence, ExpiresAt: now.Add(lease), At: now, Reason: listeners.ReasonRefreshed})
		if err != nil {
			return control.Receipt{}, err
		}
		current, hasCurrent := s.Filters.Rule(key)
		var currentPtr *filters.Rule
		if hasCurrent {
			currentPtr = &current
		}
		rule, err := filters.ApplyRecord(member, currentPtr, message.Header, record, now)
		if err != nil {
			return control.Receipt{}, err
		}
		if rule != nil {
			if _, err := s.Filters.Set(member, *rule); err != nil {
				return control.Receipt{}, err
			}
		}
		if changed {
			receipt.Applied++
		} else {
			receipt.Duplicate = true
		}
	}
	s.replay.Record(message.Header)
	return receipt, nil
}

func (s *Service) DecodeAndApply(frame []byte) (control.Receipt, error) {
	message, err := control.Decode(frame)
	if err != nil {
		return control.Receipt{}, err
	}
	return s.ApplyControl(message)
}

func (s *Service) PublishPlan(interfaceName string, group, source netip.Addr) (filters.Plan, error) {
	members := s.Listeners.Active(interfaceName, s.clock.Now())
	plan := s.Filters.BuildPlan(interfaceName, group, source, members, s.clock.Now())
	if err := s.Plans.Publish(plan); err != nil {
		return filters.Plan{}, err
	}
	return plan, nil
}

func (s *Service) Send(datagram forward.Datagram) (forward.Result, monitor.Report, error) {
	result, err := s.Forward.Forward(datagram)
	if err != nil {
		return result, monitor.Report{}, err
	}
	key := filters.PlanKey{Interface: datagram.Interface, Group: datagram.Group.Unmap(), Source: datagram.Source.Unmap()}
	plan, ok := s.Plans.Current(key)
	if !ok {
		return result, monitor.Report{}, errors.New("forwarded without observable plan")
	}
	report := s.Monitor.Reconcile(plan, datagram.ID, result.Receipts, s.Listeners.Active(datagram.Interface, s.clock.Now()))
	s.Ledger.Add(report)
	return result, report, nil
}

func (s *Service) RebuildPlans(sources []netip.Addr) ([]filters.Plan, error) {
	groups := make(map[string]struct {
		iface string
		group netip.Addr
	})
	for _, member := range s.Listeners.Active("", s.clock.Now()) {
		key := member.Key.Interface + "\x00" + member.Key.Group.String()
		groups[key] = struct {
			iface string
			group netip.Addr
		}{member.Key.Interface, member.Key.Group}
	}
	plans := make([]filters.Plan, 0, len(groups)*len(sources))
	for _, item := range groups {
		for _, source := range sources {
			plan, err := s.PublishPlan(item.iface, item.group, source)
			if err != nil {
				return nil, err
			}
			plans = append(plans, plan)
		}
	}
	return plans, nil
}
