// Package controller implements the control-plane service: it tracks live
// gateway instances from authenticated exchange heartbeats, smooths hot-key
// demand reports, computes demand-proportional refill shares, and returns
// directives for the hottest keys.
package controller

import (
	"context"
	"log/slog"
	"math"
	"sort"
	"strings"
	"sync"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/MikelGV/Rate-Limit/internal/clock"
	"github.com/MikelGV/Rate-Limit/internal/controlpb"
	"github.com/MikelGV/Rate-Limit/internal/keytoken"
)

// Options wires the controller service to its clock and logger.
type Options struct {
	Clock  clock.Clock
	Logger *slog.Logger
}

type reportKey struct {
	ruleID   string
	keyToken string
}

type demandSample struct {
	value      float64
	lastUpdate time.Time
}

type keyDemand struct {
	instances map[string]demandSample
}

type keyShares struct {
	key       reportKey
	aggregate float64
	shares    map[string]float64
}

// Service is the controller's gRPC service implementation.
type Service struct {
	controlpb.UnimplementedControlPlaneServer
	clock          clock.Clock
	logger         *slog.Logger
	mode           Mode
	syncInterval   time.Duration
	livenessWindow time.Duration
	kDirective     int
	shareFloor     float64
	directiveTTL   time.Duration
	ewmaTau        float64

	mu       sync.Mutex
	lastSeen map[string]time.Time
	keys     map[reportKey]*keyDemand
}

// New builds the controller service from a validated config.
func New(cfg Config, opts Options) *Service {
	clk := opts.Clock
	if clk == nil {
		clk = clock.System{}
	}
	logger := opts.Logger
	if logger == nil {
		logger = slog.Default()
	}
	service := &Service{
		clock:    clk,
		logger:   logger,
		lastSeen: make(map[string]time.Time),
		keys:     make(map[reportKey]*keyDemand),
	}
	service.applyConfig(cfg)
	return service
}

// applyConfig applies the startup config. A zero value means the default for
// numeric fields; an empty or unrecognised mode falls back to off so a new
// service never sends directives without a valid configuration.
func (s *Service) applyConfig(cfg Config) {
	interval := cfg.SyncInterval
	if interval <= 0 {
		interval = DefaultSyncInterval
	}
	kDirective := cfg.KDirective
	if kDirective <= 0 {
		kDirective = DefaultKDirective
	}
	shareFloor := cfg.ShareFloor
	if shareFloor < 0 || shareFloor > 1 {
		shareFloor = DefaultShareFloorFraction
	}
	ttlIntervals := cfg.DirectiveTTLIntervals
	if ttlIntervals <= 0 {
		ttlIntervals = DefaultDirectiveTTLIntervals
	}
	ewmaIntervals := cfg.EWMAIntervals
	if ewmaIntervals <= 0 {
		ewmaIntervals = DefaultEWMAIntervals
	}
	mode, ok := normalizeMode(cfg.Mode)
	if !ok {
		mode = ModeOff
	}

	s.mode = mode
	s.syncInterval = interval
	s.livenessWindow = LivenessIntervals * interval
	s.kDirective = kDirective
	s.shareFloor = shareFloor
	s.directiveTTL = time.Duration(ttlIntervals) * interval
	s.ewmaTau = float64(ewmaIntervals) * interval.Seconds()
}

// Reload changes the controller mode. An empty mode means off; an unrecognised
// mode is ignored so a bad direct call cannot change a running controller.
// The listen address, bearer token, sync interval, and share tunables are
// fixed at startup. Existing soft state is kept, so switching back to apply
// resumes from the last reports.
func (s *Service) Reload(cfg Config) {
	mode, ok := normalizeMode(cfg.Mode)
	if !ok {
		return
	}
	s.mu.Lock()
	previous := s.mode
	s.mode = mode
	s.mu.Unlock()
	if previous != mode {
		s.logger.Info("controller mode changed", "from", string(previous), "to", string(mode))
	}
}

// Exchange records the instance heartbeat and hot-key report, then returns the
// live instance count and, in apply mode, directives for the hottest keys.
// An empty report is a valid heartbeat.
func (s *Service) Exchange(ctx context.Context, req *controlpb.ExchangeRequest) (*controlpb.ExchangeResponse, error) {
	if req == nil {
		return nil, status.Error(codes.InvalidArgument, "request is required")
	}
	instanceID := req.GetInstanceId()
	if strings.TrimSpace(instanceID) == "" {
		return nil, status.Error(codes.InvalidArgument, "instance_id is required")
	}
	now := s.clock.Now()

	s.mu.Lock()
	defer s.mu.Unlock()
	s.pruneLocked(now)
	s.lastSeen[instanceID] = now
	n := len(s.lastSeen)

	if s.mode == ModeOff {
		return &controlpb.ExchangeResponse{InstanceCount: uint32(n)}, nil
	}
	s.updateDemandLocked(instanceID, req.GetReport(), now)
	computed := s.computeSharesLocked(n)

	if s.mode == ModeObserve {
		s.logComputedShares(instanceID, computed, n)
		return &controlpb.ExchangeResponse{InstanceCount: uint32(n)}, nil
	}
	return &controlpb.ExchangeResponse{
		InstanceCount: uint32(n),
		Directives:    s.directivesLocked(instanceID, computed),
	}, nil
}

func (s *Service) pruneLocked(now time.Time) {
	for id, seen := range s.lastSeen {
		if now.Sub(seen) > s.livenessWindow {
			delete(s.lastSeen, id)
			s.removeInstanceLocked(id)
		}
	}
}

func (s *Service) removeInstanceLocked(instanceID string) {
	for key, demand := range s.keys {
		delete(demand.instances, instanceID)
		if len(demand.instances) == 0 {
			delete(s.keys, key)
		}
	}
}

// updateDemandLocked smooths each per-instance demand sample with an EWMA
// whose time constant is configured in sync intervals. Keys absent from this
// report are updated with a zero sample so demand decays instead of sticking.
func (s *Service) updateDemandLocked(instanceID string, report *controlpb.Report, now time.Time) {
	reported := make(map[reportKey]float64)
	if report != nil {
		for _, hotKey := range report.GetHotKeys() {
			if hotKey == nil || hotKey.GetRuleId() == "" || hotKey.GetKeyToken() == "" {
				continue
			}
			key := reportKey{ruleID: hotKey.GetRuleId(), keyToken: hotKey.GetKeyToken()}
			reported[key] += float64(hotKey.GetAllowed()) + float64(hotKey.GetRejected())
		}
	}

	for key, demand := range s.keys {
		sample, ok := reported[key]
		if !ok {
			if _, hasEntry := demand.instances[instanceID]; !hasEntry {
				continue
			}
		}
		entry, hasEntry := demand.instances[instanceID]
		if !hasEntry {
			// A reported key that this instance has not sent before starts at
			// its first sample, including a zero-demand hot key so the
			// controller can assign the default share 1/N.
			demand.instances[instanceID] = demandSample{value: sample, lastUpdate: now}
			delete(reported, key)
			continue
		}
		entry = smooth(entry, sample, now, s.ewmaTau)
		if !ok && entry.value < 1e-9 {
			// A key no longer reported has decayed away.
			delete(demand.instances, instanceID)
			if len(demand.instances) == 0 {
				delete(s.keys, key)
			}
		} else {
			demand.instances[instanceID] = entry
		}
		delete(reported, key)
	}

	for key, sample := range reported {
		demand := s.keys[key]
		if demand == nil {
			demand = &keyDemand{instances: make(map[string]demandSample)}
			s.keys[key] = demand
		}
		demand.instances[instanceID] = demandSample{value: sample, lastUpdate: now}
	}
}

func smooth(entry demandSample, sample float64, now time.Time, tau float64) demandSample {
	elapsed := now.Sub(entry.lastUpdate).Seconds()
	if elapsed <= 0 || tau <= 0 {
		return demandSample{value: entry.value, lastUpdate: now}
	}
	alpha := 1 - math.Exp(-elapsed/tau)
	return demandSample{
		value:      entry.value + alpha*(sample-entry.value),
		lastUpdate: now,
	}
}

func (s *Service) liveInstancesLocked() []string {
	instances := make([]string, 0, len(s.lastSeen))
	for id := range s.lastSeen {
		instances = append(instances, id)
	}
	sort.Strings(instances)
	return instances
}

func (s *Service) computeSharesLocked(n int) []keyShares {
	instances := s.liveInstancesLocked()
	computed := make([]keyShares, 0, len(s.keys))
	for key, demand := range s.keys {
		values := make([]float64, len(instances))
		aggregate := 0.0
		for i, instanceID := range instances {
			entry, ok := demand.instances[instanceID]
			if !ok {
				continue
			}
			values[i] = entry.value
			aggregate += entry.value
		}
		floor := s.shareFloor / float64(n)
		shares := allocateShares(values, aggregate, n, floor)
		byInstance := make(map[string]float64, len(instances))
		for i, instanceID := range instances {
			byInstance[instanceID] = shares[i]
		}
		computed = append(computed, keyShares{key: key, aggregate: aggregate, shares: byInstance})
	}
	sort.Slice(computed, func(i, j int) bool {
		if computed[i].aggregate != computed[j].aggregate {
			return computed[i].aggregate > computed[j].aggregate
		}
		if computed[i].key.ruleID != computed[j].key.ruleID {
			return computed[i].key.ruleID < computed[j].key.ruleID
		}
		return computed[i].key.keyToken < computed[j].key.keyToken
	})
	return computed
}

// allocateShares turns per-instance demand into shares that sum to 1 and
// respect floor. Demand is allocated proportionally; instances that would fall
// below the floor are clamped and the remainder is redistributed among the
// rest. With zero aggregate demand every instance gets the default share 1/N.
func allocateShares(demand []float64, aggregate float64, n int, floor float64) []float64 {
	if n < 1 {
		n = 1
	}
	shares := make([]float64, len(demand))
	if aggregate <= 0 {
		for i := range shares {
			shares[i] = 1 / float64(n)
		}
		return shares
	}
	clamped := make([]bool, len(demand))
	remaining := 1.0
	active := len(demand)
	for active > 0 {
		activeDemand := 0.0
		for i, value := range demand {
			if !clamped[i] {
				activeDemand += value
			}
		}
		clamp := make([]int, 0, active)
		clampTotal := 0.0
		for i, value := range demand {
			if clamped[i] {
				continue
			}
			proportional := 0.0
			if activeDemand > 0 {
				proportional = remaining * value / activeDemand
			}
			if proportional < floor-1e-12 {
				clamp = append(clamp, i)
				clampTotal += floor
			}
		}
		if len(clamp) == 0 {
			break
		}
		for _, i := range clamp {
			clamped[i] = true
			shares[i] = floor
		}
		remaining -= clampTotal
		active -= len(clamp)
		if remaining < 0 {
			remaining = 0
		}
	}
	activeDemand := 0.0
	for i, value := range demand {
		if !clamped[i] {
			activeDemand += value
		}
	}
	for i, value := range demand {
		if clamped[i] {
			continue
		}
		if activeDemand > 0 {
			shares[i] = remaining * value / activeDemand
		} else if active > 0 {
			shares[i] = remaining / float64(active)
		}
	}
	return shares
}

func (s *Service) directivesLocked(instanceID string, computed []keyShares) []*controlpb.Directive {
	limit := s.kDirective
	if limit > len(computed) {
		limit = len(computed)
	}
	directives := make([]*controlpb.Directive, 0, limit)
	ttlMillis := s.directiveTTL.Milliseconds()
	if ttlMillis < 1 {
		ttlMillis = 1
	}
	for i := 0; i < limit; i++ {
		entry := computed[i]
		share, ok := entry.shares[instanceID]
		if !ok || share <= 0 || share > 1 || math.IsNaN(share) || math.IsInf(share, 0) {
			continue
		}
		directives = append(directives, &controlpb.Directive{
			RuleId:    entry.key.ruleID,
			KeyToken:  entry.key.keyToken,
			Share:     share,
			TtlMillis: ttlMillis,
		})
	}
	return directives
}

func (s *Service) logComputedShares(instanceID string, computed []keyShares, n int) {
	limit := s.kDirective
	if limit > len(computed) {
		limit = len(computed)
	}
	for i := 0; i < limit; i++ {
		entry := computed[i]
		share := entry.shares[instanceID]
		s.logger.Info("computed refill share",
			"rule_id", entry.key.ruleID,
			"key_token", keytoken.Truncate(entry.key.keyToken),
			"instance_id", instanceID,
			"share", share,
			"aggregate_demand", entry.aggregate,
			"instance_count", n)
	}
}
