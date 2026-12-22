package gateway_test

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"net"
	"net/http"
	"strings"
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
	"github.com/MikelGV/Rate-Limit/internal/keytoken"
)

type controlFunc func(context.Context, *controlpb.ExchangeRequest) (*controlpb.ExchangeResponse, error)

func (f controlFunc) Exchange(ctx context.Context, req *controlpb.ExchangeRequest) (*controlpb.ExchangeResponse, error) {
	return f(ctx, req)
}

type restartableController struct {
	controlpb.UnimplementedControlPlaneServer
	mu      sync.RWMutex
	service *controller.Service
}

func (c *restartableController) Exchange(ctx context.Context, req *controlpb.ExchangeRequest) (*controlpb.ExchangeResponse, error) {
	c.mu.RLock()
	svc := c.service
	c.mu.RUnlock()
	return svc.Exchange(ctx, req)
}

func (c *restartableController) Restart(svc *controller.Service) {
	c.mu.Lock()
	c.service = svc
	c.mu.Unlock()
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
			case 4:
				return nil, status.Error(codes.Unavailable, "controller unavailable")
			default:
				return &controlpb.ExchangeResponse{InstanceCount: 1}, nil
			}
		})
		sys := newTestSystemWithOptions(t, globalRuleConfig, gateway.Options{ControlPlane: client})
		for i := 0; i < 4; i++ {
			sys.gateway.SyncOnce(context.Background())
			if got := sys.gateway.InstanceCount(); got != 2 {
				t.Fatalf("after failed exchange %d, instance count = %d, want hint 2", i+1, got)
			}
		}
		if got := sys.gateway.Stats().FailOpenTotal; got != 0 {
			t.Fatalf("fail-open total after failed exchanges = %d, want 0", got)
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

func TestGatewayRebuildsDirectivesAfterControllerRestart(t *testing.T) {
	clk := newFakeClock(time.Unix(1_700_000_000, 0).UTC())
	controllerCfg := controller.Config{
		Mode:         controller.ModeApply,
		SyncInterval: time.Second,
		Token:        "shared-secret",
	}
	wrapper := &restartableController{service: controller.New(controllerCfg, controller.Options{Clock: clk})}
	lis := bufconn.Listen(1024 * 1024)
	server := grpc.NewServer(grpc.UnaryInterceptor(controlplane.AuthUnaryInterceptor("shared-secret")))
	controlpb.RegisterControlPlaneServer(server, wrapper)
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
	client := controlplane.NewClient(controlpb.NewControlPlaneClient(conn), "shared-secret")

	config := `
sync_interval: 1s
instance_id: gateway-a
instance_count_hint: 2
cluster_secret: test-cluster-secret
controller:
  token: shared-secret
  timeout: 250ms
rules:
  - id: sustained
    identity: ip
    capacity: 10
    refill_rate: 1
    scope: global
    mode: enforce
`
	sys := newTestSystemWithSourceWithClock(t, clk, &memorySource{contents: []byte(config)}, gateway.Options{ControlPlane: client})
	ctx := context.Background()
	const ip = "203.0.113.7"
	for i := 0; i < 10; i++ {
		if rec := sys.requestFrom(ip, "/"); rec.Code != http.StatusOK {
			t.Fatalf("drain request %d status = %d, want 200", i+1, rec.Code)
		}
	}
	if rec := sys.requestFrom(ip, "/"); rec.Code != http.StatusTooManyRequests {
		t.Fatalf("post-drain status = %d, want 429", rec.Code)
	}
	sys.advance(time.Second)
	sys.gateway.SyncOnce(ctx)
	if got := sys.gateway.InstanceCount(); got != 1 {
		t.Fatalf("N after first exchange = %d, want 1", got)
	}
	if got := sys.gateway.Stats().ActiveDirectives; got != 1 {
		t.Fatalf("active directives after first exchange = %d, want 1", got)
	}

	// Record fresh demand, then restart the controller with empty soft state.
	sys.advance(time.Second)
	if rec := sys.requestFrom(ip, "/"); rec.Code != http.StatusOK {
		t.Fatalf("request before restart status = %d, want 200", rec.Code)
	}
	wrapper.Restart(controller.New(controllerCfg, controller.Options{Clock: clk}))

	sys.advance(time.Second)
	sys.gateway.SyncOnce(ctx)
	// A response with no directives would clear the table; one directive means
	// the restarted controller rebuilt it from the gateway's report.
	if got := sys.gateway.Stats().ActiveDirectives; got != 1 {
		t.Fatalf("active directives after controller restart = %d, want 1 rebuilt from report", got)
	}
	if got := sys.gateway.InstanceCount(); got != 1 {
		t.Fatalf("N after controller restart = %d, want 1", got)
	}
	if rec := sys.requestFrom(ip, "/"); rec.Code != http.StatusOK {
		t.Fatalf("request after controller restart status = %d, want 200", rec.Code)
	}
}

func TestControllerOutageKeepsDirectivesUntilTTLThenFallsBackToDefaultShares(t *testing.T) {
	const config = `
sync_interval: 1s
instance_id: gateway-a
instance_count_hint: 2
cluster_secret: test-cluster-secret
controller:
  timeout: 250ms
rules:
  - id: a-rule
    identity: ip
    capacity: 10
    refill_rate: 1
    scope: global
    mode: enforce
    endpoints:
      - exact: /a
  - id: b-rule
    identity: ip
    capacity: 10
    refill_rate: 1
    scope: global
    mode: enforce
    endpoints:
      - exact: /b
`
	keyToken := keytoken.Derive([]byte("test-cluster-secret"), "ip:203.0.113.7")
	directives := []*controlpb.Directive{
		{RuleId: "a-rule", KeyToken: keyToken, Share: 1, TtlMillis: 3000},
		{RuleId: "b-rule", KeyToken: keyToken, Share: 1, TtlMillis: 3000},
	}
	outage := false
	client := controlFunc(func(ctx context.Context, req *controlpb.ExchangeRequest) (*controlpb.ExchangeResponse, error) {
		if outage {
			return nil, errors.New("controller unreachable")
		}
		return &controlpb.ExchangeResponse{InstanceCount: 2, Directives: directives}, nil
	})
	sys := newTestSystemWithOptions(t, config, gateway.Options{ControlPlane: client})
	ctx := context.Background()

	// Apply directives with full share before draining each rule's bucket.
	sys.gateway.SyncOnce(ctx)
	if got := sys.gateway.Stats().ActiveDirectives; got != 2 {
		t.Fatalf("active directives after successful exchange = %d, want 2", got)
	}
	for _, endpoint := range []string{"/a", "/b"} {
		for i := 0; i < 10; i++ {
			if rec := sys.requestFrom("203.0.113.7", endpoint); rec.Code != http.StatusOK {
				t.Fatalf("drain %s request %d status = %d, want 200", endpoint, i+1, rec.Code)
			}
		}
		rec := sys.requestFrom("203.0.113.7", endpoint)
		if rec.Code != http.StatusTooManyRequests {
			t.Fatalf("post-drain %s status = %d, want 429", endpoint, rec.Code)
		}
		// Share 1.0 of refill_rate 1: empty bucket resets in 10s.
		if got := rec.Header().Get("RateLimit-Reset"); got != "10" {
			t.Fatalf("%s RateLimit-Reset with directive = %q, want 10", endpoint, got)
		}
		if got := rec.Header().Get("Retry-After"); got != "1" {
			t.Fatalf("%s Retry-After with directive = %q, want 1", endpoint, got)
		}
	}

	// Controller becomes unreachable. During the directive TTL the last
	// directives still apply: full rate refills one token per second.
	outage = true
	sys.advance(time.Second)
	sys.gateway.SyncOnce(ctx)
	if got := sys.gateway.Stats().ActiveDirectives; got != 2 {
		t.Fatalf("active directives during TTL = %d, want 2", got)
	}
	for _, endpoint := range []string{"/a", "/b"} {
		rec := sys.requestFrom("203.0.113.7", endpoint)
		if rec.Code != http.StatusOK {
			t.Fatalf("%s during TTL status = %d, want 200", endpoint, rec.Code)
		}
		if got := rec.Header().Get("RateLimit-Reset"); got != "10" {
			t.Fatalf("%s RateLimit-Reset during TTL = %q, want 10", endpoint, got)
		}
		rec = sys.requestFrom("203.0.113.7", endpoint)
		if rec.Code != http.StatusTooManyRequests {
			t.Fatalf("%s second during TTL status = %d, want 429", endpoint, rec.Code)
		}
		if got := rec.Header().Get("RateLimit-Reset"); got != "10" {
			t.Fatalf("%s rejected RateLimit-Reset during TTL = %q, want 10", endpoint, got)
		}
	}

	// The TTL expires at t=3s while the outage continues. Every global rule
	// reverts to the default share 1/N = 0.5: empty buckets reset in 20s and
	// retry after 2s. Tokens accumulated before expiry are kept.
	sys.advance(2 * time.Second)
	sys.gateway.SyncOnce(ctx)
	if got := sys.gateway.Stats().ActiveDirectives; got != 0 {
		t.Fatalf("active directives after TTL = %d, want 0", got)
	}
	for _, endpoint := range []string{"/a", "/b"} {
		rec := sys.requestFrom("203.0.113.7", endpoint)
		if rec.Code != http.StatusOK {
			t.Fatalf("%s after TTL status = %d, want 200", endpoint, rec.Code)
		}
		if got := rec.Header().Get("RateLimit-Remaining"); got != "1" {
			t.Fatalf("%s RateLimit-Remaining after TTL = %q, want 1", endpoint, got)
		}
		if got := rec.Header().Get("RateLimit-Reset"); got != "18" {
			t.Fatalf("%s RateLimit-Reset after TTL = %q, want 18", endpoint, got)
		}
		rec = sys.requestFrom("203.0.113.7", endpoint)
		if rec.Code != http.StatusOK {
			t.Fatalf("%s second after TTL status = %d, want 200", endpoint, rec.Code)
		}
		if got := rec.Header().Get("RateLimit-Reset"); got != "20" {
			t.Fatalf("%s empty RateLimit-Reset after TTL = %q, want 20", endpoint, got)
		}
		rec = sys.requestFrom("203.0.113.7", endpoint)
		if rec.Code != http.StatusTooManyRequests {
			t.Fatalf("%s rejected after TTL status = %d, want 429", endpoint, rec.Code)
		}
		if got := rec.Header().Get("Retry-After"); got != "2" {
			t.Fatalf("%s Retry-After after TTL = %q, want 2", endpoint, got)
		}
		if got := rec.Header().Get("RateLimit-Reset"); got != "20" {
			t.Fatalf("%s rejected RateLimit-Reset after TTL = %q, want 20", endpoint, got)
		}
	}

	// Outage never fails open or errors on the request path: global rules
	// stay enforced on default shares.
	if got := sys.gateway.Stats().FailOpenTotal; got != 0 {
		t.Fatalf("fail-open total during outage = %d, want 0", got)
	}
	if metrics := sys.gateway.Metrics(); !strings.Contains(metrics, `ratelimit_failopen_total{reason="limiter_error"} 0`) {
		t.Fatalf("metrics during outage = %q, want zero fail-open events", metrics)
	}
}

func TestScaleEventsUpdateNAndDefaultShares(t *testing.T) {
	clk := newFakeClock(time.Unix(1_700_000_000, 0).UTC())
	controllerCfg := controller.Config{
		Mode:         controller.ModeApply,
		SyncInterval: time.Second,
		Token:        "shared-secret",
	}
	client := startBufferedController(t, controllerCfg, clk, nil)
	scaleConfig := `
sync_interval: 1s
instance_id: gateway-a
instance_count_hint: 1
cluster_secret: test-cluster-secret
controller:
  token: shared-secret
rules:
  - id: sustained
    identity: ip
    capacity: 10
    refill_rate: 1
    scope: global
    mode: enforce
`
	sys := newTestSystemWithSourceWithClock(t, clk, &memorySource{contents: []byte(scaleConfig)}, gateway.Options{ControlPlane: client})
	ctx := context.Background()

	rejectedReset := func(ip string) string {
		t.Helper()
		for i := 0; i < 10; i++ {
			if rec := sys.requestFrom(ip, "/"); rec.Code != http.StatusOK {
				t.Fatalf("%s drain request %d status = %d, want 200", ip, i+1, rec.Code)
			}
		}
		rec := sys.requestFrom(ip, "/")
		if rec.Code != http.StatusTooManyRequests {
			t.Fatalf("%s post-drain status = %d, want 429", ip, rec.Code)
		}
		return rec.Header().Get("RateLimit-Reset")
	}

	// Hint N=1: default share 1 gives a 10s reset on an empty bucket.
	if got := rejectedReset("203.0.113.1"); got != "10" {
		t.Fatalf("reset at hint N=1 = %q, want 10", got)
	}

	// Scale out: a new instance heartbeats and N updates on the next
	// exchange. Default shares become 1/2, doubling an empty bucket's reset.
	if _, err := client.Exchange(ctx, &controlpb.ExchangeRequest{
		InstanceId: "gateway-b",
		Report:     &controlpb.Report{},
	}); err != nil {
		t.Fatalf("gateway-b heartbeat returned error: %v", err)
	}
	sys.gateway.SyncOnce(ctx)
	if got := sys.gateway.InstanceCount(); got != 2 {
		t.Fatalf("N after scale out = %d, want 2", got)
	}
	if got := rejectedReset("203.0.113.2"); got != "20" {
		t.Fatalf("reset at N=2 = %q, want 20", got)
	}

	// Scale in: gateway-b stops reporting. It stays live for 3 sync intervals
	// and expires on the 4th exchange, returning N and the default share to 1.
	for i := 0; i < 4; i++ {
		sys.advance(time.Second)
		sys.gateway.SyncOnce(ctx)
		wantN := 2
		if i == 3 {
			wantN = 1
		}
		if got := sys.gateway.InstanceCount(); got != wantN {
			t.Fatalf("N after %d interval(s) of scale in = %d, want %d", i+1, got, wantN)
		}
	}
	if got := rejectedReset("203.0.113.3"); got != "10" {
		t.Fatalf("reset after scale in = %q, want 10", got)
	}
}

func TestGlobalOvershootRatioHistogramObservedPerInterval(t *testing.T) {
	client := controlFunc(func(ctx context.Context, req *controlpb.ExchangeRequest) (*controlpb.ExchangeResponse, error) {
		return &controlpb.ExchangeResponse{InstanceCount: 1}, nil
	})
	sys := newTestSystemWithOptions(t, globalRuleConfig, gateway.Options{ControlPlane: client})
	// Ten allowed (draining capacity 10) and six rejected requests for one hot
	// key in the interval. With the instance-count hint N=2 and no directive
	// yet, the effective limit is 0.5 * 1 = 0.5 tokens/s, so the ratio is
	// (10/1s) / 0.5 = 20.
	for i := 0; i < 10; i++ {
		if rec := sys.requestFrom("203.0.113.7", "/"); rec.Code != http.StatusOK {
			t.Fatalf("allowed request %d status = %d, want 200", i+1, rec.Code)
		}
	}
	for i := 0; i < 6; i++ {
		if rec := sys.requestFrom("203.0.113.7", "/"); rec.Code != http.StatusTooManyRequests {
			t.Fatalf("rejected request %d status = %d, want 429", i+1, rec.Code)
		}
	}
	sys.gateway.SyncOnce(context.Background())

	metrics := sys.gateway.Metrics()
	for _, want := range []string{
		"# TYPE ratelimit_global_overshoot_ratio histogram",
		`ratelimit_global_overshoot_ratio_bucket{rule="sustained",le="+Inf"} 1`,
		`ratelimit_global_overshoot_ratio_sum{rule="sustained"} 20`,
		`ratelimit_global_overshoot_ratio_count{rule="sustained"} 1`,
	} {
		if !strings.Contains(metrics, want) {
			t.Errorf("metrics missing %q:\n%s", want, metrics)
		}
	}
	if strings.Contains(metrics, "203.0.113") {
		t.Errorf("metrics leaked a raw identity value:\n%s", metrics)
	}
}

func TestStaleDirectiveStateIsExposedThroughMetrics(t *testing.T) {
	failing := false
	client := controlFunc(func(ctx context.Context, req *controlpb.ExchangeRequest) (*controlpb.ExchangeResponse, error) {
		if failing {
			return nil, errors.New("controller unreachable")
		}
		return &controlpb.ExchangeResponse{InstanceCount: 2}, nil
	})
	sys := newTestSystemWithOptions(t, globalRuleConfig, gateway.Options{ControlPlane: client})
	ctx := context.Background()
	sys.gateway.SyncOnce(ctx)
	if sys.gateway.Stats().DirectivesStale {
		t.Fatalf("fresh exchange marked directives stale")
	}
	if metrics := sys.gateway.Metrics(); !strings.Contains(metrics, "ratelimit_directives_stale 0") {
		t.Fatalf("metrics before stale threshold = %q, want ratelimit_directives_stale 0", metrics)
	}

	// The alert threshold is 10 sync intervals. At exactly the boundary the
	// instance is not stale yet; one more interval past it is stale.
	failing = true
	sys.advance(10 * time.Second)
	sys.gateway.SyncOnce(ctx)
	if sys.gateway.Stats().DirectivesStale {
		t.Fatalf("directives marked stale at exactly 10 sync intervals")
	}
	sys.advance(time.Second)
	sys.gateway.SyncOnce(ctx)
	if !sys.gateway.Stats().DirectivesStale {
		t.Fatalf("directives not marked stale past 10 sync intervals")
	}
	if metrics := sys.gateway.Metrics(); !strings.Contains(metrics, "ratelimit_directives_stale 1") {
		t.Fatalf("metrics after stale threshold = %q, want ratelimit_directives_stale 1", metrics)
	}

	// A successful exchange clears staleness even though directives expired.
	failing = false
	sys.gateway.SyncOnce(ctx)
	if sys.gateway.Stats().DirectivesStale {
		t.Fatalf("successful exchange did not clear stale state")
	}
}

func TestStaleDirectiveMetricRequiresAnActiveGlobalRule(t *testing.T) {
	// Without a configured controller there is no control plane to be stale
	// against, even after a long time.
	sys := newTestSystemWithOptions(t, globalRuleConfig, gateway.Options{})
	sys.advance(11 * time.Second)
	sys.gateway.SyncOnce(context.Background())
	if sys.gateway.Stats().DirectivesStale {
		t.Fatalf("no controller configured but directives marked stale")
	}

	// With a controller but no active global rule there is nothing to alert on.
	client := controlFunc(func(ctx context.Context, req *controlpb.ExchangeRequest) (*controlpb.ExchangeResponse, error) {
		return nil, errors.New("controller unreachable")
	})
	localOnly := `
sync_interval: 1s
instance_id: gateway-a
controller:
  token: shared-secret
rules:
  - id: burst
    identity: ip
    capacity: 10
    refill_rate: 1
    scope: local
    mode: enforce
`
	sys = newTestSystemWithOptions(t, localOnly, gateway.Options{ControlPlane: client})
	sys.advance(11 * time.Second)
	sys.gateway.SyncOnce(context.Background())
	if sys.gateway.Stats().DirectivesStale {
		t.Fatalf("no active global rule but directives marked stale")
	}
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
		sys.upstream.Add(1)
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("upstream"))
	}))
	return sys
}
