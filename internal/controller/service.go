// Package controller implements the control-plane service: it tracks live
// gateway instances from authenticated exchange heartbeats and returns the
// current live instance count N.
package controller

import (
	"context"
	"log/slog"
	"strings"
	"sync"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/MikelGV/Rate-Limit/internal/clock"
	"github.com/MikelGV/Rate-Limit/internal/controlpb"
)

// Options wires the controller service to its clock and logger.
type Options struct {
	Clock  clock.Clock
	Logger *slog.Logger
}

// Service is the controller's gRPC service implementation.
type Service struct {
	controlpb.UnimplementedControlPlaneServer
	clock          clock.Clock
	logger         *slog.Logger
	mode           Mode
	syncInterval   time.Duration
	livenessWindow time.Duration

	mu       sync.Mutex
	lastSeen map[string]time.Time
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
	interval := cfg.SyncInterval
	if interval <= 0 {
		interval = DefaultSyncInterval
	}
	return &Service{
		clock:          clk,
		logger:         logger,
		mode:           cfg.Mode,
		syncInterval:   interval,
		livenessWindow: LivenessIntervals * interval,
		lastSeen:       make(map[string]time.Time),
	}
}

// Exchange records the instance heartbeat and returns the live instance count.
// An empty report is a valid heartbeat. Directives are not computed yet; the
// walking skeleton always leaves instances on default shares.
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
	return &controlpb.ExchangeResponse{InstanceCount: uint32(n)}, nil
}

func (s *Service) pruneLocked(now time.Time) {
	for id, seen := range s.lastSeen {
		if now.Sub(seen) > s.livenessWindow {
			delete(s.lastSeen, id)
		}
	}
}
