package gateway_test

import (
	"context"
	"io"
	"log/slog"
	"net"
	"net/http"
	"sync"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/grpc/test/bufconn"

	"github.com/MikelGV/Rate-Limit/internal/controller"
	"github.com/MikelGV/Rate-Limit/internal/controlpb"
	"github.com/MikelGV/Rate-Limit/internal/controlplane"
	"github.com/MikelGV/Rate-Limit/internal/gateway"
)

type controlFunc func(context.Context, *controlpb.ExchangeRequest) (*controlpb.ExchangeResponse, error)

func (f controlFunc) Exchange(ctx context.Context, req *controlpb.ExchangeRequest) (*controlpb.ExchangeResponse, error) {
	return f(ctx, req)
}

type gatewayRecordingInterceptor struct {
	mu       sync.Mutex
	requests []*controlpb.ExchangeRequest
	ch       chan *controlpb.ExchangeRequest
}

func (r *gatewayRecordingInterceptor) unary(ctx context.Context, req any, info *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (any, error) {
	if request, ok := req.(*controlpb.ExchangeRequest); ok {
		r.mu.Lock()
		r.requests = append(r.requests, request)
		r.mu.Unlock()
		if r.ch != nil {
			select {
			case r.ch <- request:
			default:
			}
		}
	}
	return handler(ctx, req)
}

func (r *gatewayRecordingInterceptor) snapshot() []*controlpb.ExchangeRequest {
	r.mu.Lock()
	defer r.mu.Unlock()
	out := make([]*controlpb.ExchangeRequest, len(r.requests))
	copy(out, r.requests)
	return out
}

func startBufferedController(t *testing.T, cfg controller.Config, clk interface{ Now() time.Time }, recorder *gatewayRecordingInterceptor) gateway.ControlPlaneClient {
	t.Helper()
	lis := bufconn.Listen(1024 * 1024)
	service := controller.New(cfg, controller.Options{Clock: clk})
	interceptors := []grpc.UnaryServerInterceptor{controlplane.AuthUnaryInterceptor(cfg.Token)}
	if recorder != nil {
		interceptors = append(interceptors, recorder.unary)
	}
	server := grpc.NewServer(grpc.ChainUnaryInterceptor(interceptors...))
	controlpb.RegisterControlPlaneServer(server, service)
	go func() { _ = server.Serve(lis) }()
	t.Cleanup(func() {
		server.Stop()
		_ = lis.Close()
	})

	conn, err := grpc.NewClient("passthrough:///bufnet",
		grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) { return lis.DialContext(ctx) }),
		grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatalf("grpc.NewClient returned error: %v", err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	return controlplane.NewClient(controlpb.NewControlPlaneClient(conn), cfg.Token)
}

const globalRuleConfig = `
sync_interval: 1s
instance_id: gateway-a
instance_count_hint: 2
cluster_secret: test-cluster-secret
controller:
  timeout: 250ms
rules:
  - id: sustained
    identity: ip
    capacity: 10
    refill_rate: 1
    scope: global
    mode: enforce
`

func TestGlobalRuleUsesHintBeforeExchangeAndCachesReturnedN(t *testing.T) {
	var requests []*controlpb.ExchangeRequest
	client := controlFunc(func(ctx context.Context, req *controlpb.ExchangeRequest) (*controlpb.ExchangeResponse, error) {
		requests = append(requests, req)
		return &controlpb.ExchangeResponse{InstanceCount: 1}, nil
	})
	sys := newTestSystemWithOptions(t, globalRuleConfig, gateway.Options{ControlPlane: client})

	// Drain the full capacity C=10 with the configured hint N=2.
	for i := 0; i < 10; i++ {
		if rec := sys.requestFrom("203.0.113.7", "/"); rec.Code != 200 {
			t.Fatalf("drain request %d status = %d, want 200", i+1, rec.Code)
		}
	}
	if rec := sys.requestFrom("203.0.113.7", "/"); rec.Code != 429 {
		t.Fatalf("request after drain status = %d, want 429", rec.Code)
	}

	// Hint N=2 gives refill rate (1/2)*R = 0.5 tokens/s: 2s yields one token.
	sys.advance(2 * time.Second)
	if rec := sys.requestFrom("203.0.113.7", "/"); rec.Code != 200 {
		t.Fatalf("request after 2s at hint share status = %d, want 200", rec.Code)
	}
	if rec := sys.requestFrom("203.0.113.7", "/"); rec.Code != 429 {
		t.Fatalf("second request after one refilled token status = %d, want 429", rec.Code)
	}

	// First successful exchange returns N=1 and caches it.
	sys.gateway.SyncOnce(context.Background())
	if len(requests) != 1 {
		t.Fatalf("exchange requests = %d, want 1", len(requests))
	}
	if requests[0].GetInstanceId() != "gateway-a" {
		t.Fatalf("instance_id = %q, want gateway-a", requests[0].GetInstanceId())
	}
	hotKeys := requests[0].GetReport().GetHotKeys()
	if len(hotKeys) != 1 {
		t.Fatalf("hot-key report = %+v, want one drained key", requests[0].GetReport())
	}
	if hotKeys[0].GetRuleId() != "sustained" || hotKeys[0].GetAllowed() != 11 || hotKeys[0].GetRejected() != 2 {
		t.Fatalf("hot key = %+v, want sustained allowed=11 rejected=2", hotKeys[0])
	}
	if hotKeys[0].GetKeyToken() == "" || hotKeys[0].GetKeyToken() == "ip:203.0.113.7" {
		t.Fatalf("key token = %q, want a derived opaque token", hotKeys[0].GetKeyToken())
	}
	if got := sys.gateway.InstanceCount(); got != 1 {
		t.Fatalf("cached instance count = %d, want 1", got)
	}

	// Cached N=1 switches the bucket to R=1 token/s: 2s yields two tokens.
	sys.advance(2 * time.Second)
	for i := 0; i < 2; i++ {
		if rec := sys.requestFrom("203.0.113.7", "/"); rec.Code != 200 {
			t.Fatalf("request %d after N=1 refill status = %d, want 200", i+1, rec.Code)
		}
	}
	if rec := sys.requestFrom("203.0.113.7", "/"); rec.Code != 429 {
		t.Fatalf("third request after N=1 refill status = %d, want 429", rec.Code)
	}
}

func TestGatewayHeartbeatEverySyncIntervalOverGRPC(t *testing.T) {
	recorder := &gatewayRecordingInterceptor{ch: make(chan *controlpb.ExchangeRequest, 16)}
	client := startBufferedController(t, controller.Config{
		Mode:         controller.ModeApply,
		SyncInterval: time.Second,
		Token:        "shared-secret",
	}, newFakeClock(time.Unix(1_700_000_000, 0).UTC()), recorder)

	sys := newTestSystemWithOptions(t, `
sync_interval: 10ms
instance_id: heartbeat-gateway
instance_count_hint: 3
controller:
  token: shared-secret
rules: []
`, gateway.Options{ControlPlane: client})

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		defer close(done)
		sys.gateway.Run(ctx)
	}()
	t.Cleanup(func() {
		cancel()
		<-done
	})

	timeout := time.After(2 * time.Second)
	for i := 0; i < 2; i++ {
		select {
		case <-timeout:
			t.Fatalf("timed out waiting for heartbeat %d", i+1)
		case request := <-recorder.ch:
			if got := request.GetInstanceId(); got != "heartbeat-gateway" {
				t.Fatalf("instance_id = %q, want heartbeat-gateway", got)
			}
			if request.GetReport() == nil || len(request.GetReport().GetHotKeys()) != 0 {
				t.Fatalf("heartbeat report = %+v, want empty report", request.GetReport())
			}
		}
	}
	// Let the heartbeat response update the cached N.
	deadline := time.Now().Add(2 * time.Second)
	for sys.gateway.InstanceCount() != 1 && time.Now().Before(deadline) {
		select {
		case <-ctx.Done():
			t.Fatalf("context unexpectedly canceled")
		case <-time.After(time.Millisecond):
		}
	}
	if got := sys.gateway.InstanceCount(); got != 1 {
		t.Fatalf("instance count after heartbeat = %d, want 1", got)
	}
}

func TestGatewayControllerIntegrationScaleEventsUpdateN(t *testing.T) {
	// The controller shares the gateway's controllable clock so liveness is
	// deterministic.
	clk := newFakeClock(time.Unix(1_700_000_000, 0).UTC())
	cfg := controller.Config{Mode: controller.ModeApply, SyncInterval: time.Second, Token: "shared-secret"}
	recorder := &gatewayRecordingInterceptor{}
	client := startBufferedController(t, cfg, clk, recorder)
	sys := newTestSystemWithSourceWithClock(t, clk, &memorySource{contents: []byte(globalRuleConfig)}, gateway.Options{ControlPlane: client})

	ctx := context.Background()
	// Drain with hint N=2 and verify default share refill.
	for i := 0; i < 10; i++ {
		if rec := sys.requestFrom("203.0.113.7", "/"); rec.Code != 200 {
			t.Fatalf("drain %d status = %d, want 200", i+1, rec.Code)
		}
	}
	sys.advance(2 * time.Second)
	if rec := sys.requestFrom("203.0.113.7", "/"); rec.Code != 200 {
		t.Fatalf("hint-share refill status = %d, want 200", rec.Code)
	}

	// First exchange: only gateway-a is live, so N=1.
	sys.gateway.SyncOnce(ctx)
	if got := sys.gateway.InstanceCount(); got != 1 {
		t.Fatalf("instance count after first exchange = %d, want 1", got)
	}
	if requests := recorder.snapshot(); len(requests) != 1 ||
		requests[0].GetInstanceId() != "gateway-a" ||
		len(requests[0].GetReport().GetHotKeys()) != 1 {
		t.Fatalf("recorded exchange requests = %+v", requests)
	}
	if hotKey := recorder.snapshot()[0].GetReport().GetHotKeys()[0]; hotKey.GetAllowed() != 11 || hotKey.GetRejected() != 0 {
		t.Fatalf("hot key = %+v, want sustained allowed=11 rejected=0", hotKey)
	}

	// Scale out: another instance heartbeats and N becomes 2 on the next
	// exchange.
	if _, err := client.Exchange(ctx, &controlpb.ExchangeRequest{
		InstanceId: "gateway-b",
		Report:     &controlpb.Report{},
	}); err != nil {
		t.Fatalf("gateway-b exchange returned error: %v", err)
	}
	sys.gateway.SyncOnce(ctx)
	if got := sys.gateway.InstanceCount(); got != 2 {
		t.Fatalf("instance count after scale out = %d, want 2", got)
	}

	// gateway-b stops heartbeating. It stays live for 3 sync intervals and is
	// then pruned; gateway-a keeps heartbeating each interval.
	for i := 0; i < 3; i++ {
		sys.advance(time.Second)
		sys.gateway.SyncOnce(ctx)
		if got := sys.gateway.InstanceCount(); got != 2 {
			t.Fatalf("instance count at %d interval(s) after scale in = %d, want 2", i+1, got)
		}
	}
	sys.advance(time.Second)
	sys.gateway.SyncOnce(ctx)
	if got := sys.gateway.InstanceCount(); got != 1 {
		t.Fatalf("instance count after gateway-b expired = %d, want 1", got)
	}
}

func TestSyncFailuresAreMissedIntervalsWithNoRequestPathImpact(t *testing.T) {
	t.Run("deadline, late response, and auth failure leave N unchanged", func(t *testing.T) {
		var calls int
		client := controlFunc(func(ctx context.Context, req *controlpb.ExchangeRequest) (*controlpb.ExchangeResponse, error) {
			calls++
			deadline, ok := ctx.Deadline()
			if !ok {
				t.Errorf("exchange context has no deadline")
			} else if remaining := time.Until(deadline); remaining <= 0 || remaining > 300*time.Millisecond {
				t.Errorf("deadline remaining = %v, want within configured 250ms timeout", remaining)
			}
			switch calls {
			case 1:
				return nil, context.DeadlineExceeded
			case 2:
				// Ignore the expired context and return a late success.
				<-ctx.Done()
				return &controlpb.ExchangeResponse{InstanceCount: 99}, nil
			case 3:
				return nil, status.Error(codes.Unauthenticated, "unauthenticated")
			default:
				return &controlpb.ExchangeResponse{InstanceCount: 1}, nil
			}
		})
		sys := newTestSystemWithOptions(t, globalRuleConfig, gateway.Options{ControlPlane: client})
		for i := 0; i < 3; i++ {
			sys.gateway.SyncOnce(context.Background())
			if got := sys.gateway.InstanceCount(); got != 2 {
				t.Fatalf("after failed exchange %d, instance count = %d, want hint 2", i+1, got)
			}
		}
		// Request path does not call the controller and still enforces.
		before := calls
		if rec := sys.requestFrom("203.0.113.7", "/"); rec.Code != 200 {
			t.Fatalf("request after failed exchanges status = %d, want 200", rec.Code)
		}
		if calls != before {
			t.Fatalf("request path invoked controller: calls %d -> %d", before, calls)
		}
		// A later successful exchange recovers and caches N.
		sys.gateway.SyncOnce(context.Background())
		if got := sys.gateway.InstanceCount(); got != 1 {
			t.Fatalf("instance count after recovery = %d, want 1", got)
		}
	})

	t.Run("blocked exchange does not block requests", func(t *testing.T) {
		started := make(chan struct{})
		release := make(chan struct{})
		client := controlFunc(func(ctx context.Context, req *controlpb.ExchangeRequest) (*controlpb.ExchangeResponse, error) {
			close(started)
			<-release
			return &controlpb.ExchangeResponse{InstanceCount: 1}, nil
		})
		sys := newTestSystemWithOptions(t, globalRuleConfig, gateway.Options{ControlPlane: client})
		done := make(chan struct{})
		go func() {
			defer close(done)
			sys.gateway.SyncOnce(context.Background())
		}()
		<-started
		rec := sys.requestFrom("203.0.113.7", "/")
		if rec.Code != 200 {
			t.Fatalf("request while exchange blocked status = %d, want 200", rec.Code)
		}
		close(release)
		<-done
	})
}

func newTestSystemWithSourceWithClock(t *testing.T, clk *fakeClock, src *memorySource, opts gateway.Options) *testSystem {
	t.Helper()
	opts.Clock = clk
	opts.ConfigSource = src.Read
	if opts.Logger == nil {
		opts.Logger = slog.New(slog.NewTextHandler(io.Discard, nil))
	}
	gw := gateway.New(opts)
	sys := &testSystem{t: t, clock: clk, source: src, gateway: gw}
	sys.handler = gw.Wrap(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		sys.upstream++
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("upstream"))
	}))
	return sys
}
