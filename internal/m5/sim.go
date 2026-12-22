package m5

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/url"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/MikelGV/Rate-Limit/internal/controller"
	"github.com/MikelGV/Rate-Limit/internal/controlpb"
	"github.com/MikelGV/Rate-Limit/internal/gateway"
)

// simClock is a lock-free controllable clock for deterministic simulations.
type simClock struct {
	nanos atomic.Int64
}

func newSimClock(now time.Time) *simClock {
	c := &simClock{}
	c.nanos.Store(now.UnixNano())
	return c
}

func (c *simClock) Now() time.Time {
	return time.Unix(0, c.nanos.Load()).UTC()
}

func (c *simClock) Advance(d time.Duration) {
	c.nanos.Add(int64(d))
}

func (c *simClock) Set(now time.Time) {
	c.nanos.Store(now.UnixNano())
}

type configSource struct {
	mu       sync.RWMutex
	contents []byte
}

func newConfigSource(contents string) *configSource {
	return &configSource{contents: []byte(contents)}
}

func (s *configSource) Read() ([]byte, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return append([]byte(nil), s.contents...), nil
}

func (s *configSource) Set(contents string) {
	s.mu.Lock()
	s.contents = []byte(contents)
	s.mu.Unlock()
}

// serviceControlClient adapts an in-process controller.Service to the
// gateway's ControlPlaneClient seam and can simulate an outage.
type serviceControlClient struct {
	mu       sync.RWMutex
	service  *controller.Service
	outage   atomic.Bool
	onResult func(req *controlpb.ExchangeRequest, resp *controlpb.ExchangeResponse)
}

func newServiceControlClient(service *controller.Service) *serviceControlClient {
	return &serviceControlClient{service: service}
}

func (c *serviceControlClient) Exchange(ctx context.Context, req *controlpb.ExchangeRequest) (*controlpb.ExchangeResponse, error) {
	if c.outage.Load() {
		return nil, errors.New("controller outage")
	}
	c.mu.RLock()
	service := c.service
	c.mu.RUnlock()
	if service == nil {
		return nil, errors.New("controller unavailable")
	}
	resp, err := service.Exchange(ctx, req)
	if err == nil && c.onResult != nil {
		c.onResult(req, resp)
	}
	return resp, err
}

func (c *serviceControlClient) SetOutage(down bool) {
	c.outage.Store(down)
}

func (c *serviceControlClient) setService(service *controller.Service) {
	c.mu.Lock()
	c.service = service
	c.mu.Unlock()
}

// fastRecorder is a minimal reusable ResponseWriter for high-volume harness
// calls; it only tracks the status code.
type fastRecorder struct {
	header http.Header
	status int
}

func newFastRecorder() *fastRecorder {
	return &fastRecorder{header: make(http.Header)}
}

func (w *fastRecorder) Header() http.Header { return w.header }

func (w *fastRecorder) Write(p []byte) (int, error) { return len(p), nil }

func (w *fastRecorder) WriteHeader(code int) { w.status = code }

func (w *fastRecorder) reset() {
	w.status = 0
	for key := range w.header {
		delete(w.header, key)
	}
}

type simInstance struct {
	id      string
	gateway *gateway.Gateway
	handler http.Handler
	rec     *fastRecorder
}

func newSimInstance(clk *simClock, source func() ([]byte, error), client gateway.ControlPlaneClient, id string) *simInstance {
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	gw := gateway.New(gateway.Options{
		Clock:        clk,
		ConfigSource: source,
		Logger:       logger,
		Validator:    gateway.StubValidator{},
		ControlPlane: client,
	})
	rec := newFastRecorder()
	handler := gw.Wrap(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
	}))
	return &simInstance{id: id, gateway: gw, handler: handler, rec: rec}
}

func (i *simInstance) requestIP(ip, path string) int {
	i.rec.reset()
	i.handler.ServeHTTP(i.rec, newIPRequest(ip, path))
	if i.rec.status == 0 {
		return http.StatusOK
	}
	return i.rec.status
}

func newIPRequest(ip, path string) *http.Request {
	if path == "" {
		path = "/"
	}
	return &http.Request{
		Method:     http.MethodGet,
		URL:        &url.URL{Path: path},
		RemoteAddr: ip + ":12345",
		Header:     make(http.Header),
	}
}

func serveRequest(handler http.Handler, rec *fastRecorder, req *http.Request) int {
	rec.reset()
	handler.ServeHTTP(rec, req)
	if rec.status == 0 {
		return http.StatusOK
	}
	return rec.status
}

func buildGatewayConfig(instanceID string, hint int, syncInterval time.Duration, bucketCap, kReport int, rules string, extraOptions ...string) string {
	var b strings.Builder
	fmt.Fprintf(&b, "sync_interval: %s\n", syncInterval)
	if instanceID != "" {
		fmt.Fprintf(&b, "instance_id: %s\n", instanceID)
	}
	if hint > 0 {
		fmt.Fprintf(&b, "instance_count_hint: %d\n", hint)
	}
	if bucketCap > 0 {
		fmt.Fprintf(&b, "bucket_cap: %d\n", bucketCap)
	}
	if kReport > 0 {
		fmt.Fprintf(&b, "k_report: %d\n", kReport)
	}
	for _, option := range extraOptions {
		b.WriteString(option)
		if !strings.HasSuffix(option, "\n") {
			b.WriteString("\n")
		}
	}
	b.WriteString("cluster_secret: m5-cluster-secret\n")
	if strings.TrimSpace(rules) == "" {
		b.WriteString("rules: []\n")
	} else {
		b.WriteString("rules:\n")
		b.WriteString(rules)
		if !strings.HasSuffix(rules, "\n") {
			b.WriteString("\n")
		}
	}
	return b.String()
}

func globalRuleYAML(id string, capacity int, refillRate float64) string {
	return fmt.Sprintf("  - id: %s\n    identity: ip\n    capacity: %d\n    refill_rate: %g\n    scope: global\n    mode: enforce\n",
		id, capacity, refillRate)
}

func localRuleYAML(id string, capacity int, refillRate float64) string {
	return fmt.Sprintf("  - id: %s\n    identity: ip\n    capacity: %d\n    refill_rate: %g\n    scope: local\n    mode: enforce\n",
		id, capacity, refillRate)
}

func experimentControllerConfig(syncInterval time.Duration, kDirective int) controller.Config {
	if kDirective <= 0 {
		kDirective = controller.DefaultKDirective
	}
	return controller.Config{
		Mode:                  controller.ModeApply,
		SyncInterval:          syncInterval,
		Token:                 "m5-token",
		KDirective:            kDirective,
		ShareFloor:            controller.DefaultShareFloorFraction,
		DirectiveTTLIntervals: controller.DefaultDirectiveTTLIntervals,
		EWMAIntervals:         controller.DefaultEWMAIntervals,
	}
}

func controllerServiceFor(clk *simClock, syncInterval time.Duration, kDirective int) *controller.Service {
	return controller.New(experimentControllerConfig(syncInterval, kDirective), controller.Options{Clock: clk})
}

type experimentCluster struct {
	clock     *simClock
	service   *controller.Service
	client    *serviceControlClient
	instances []*simInstance
}

func newExperimentCluster(n int, syncInterval time.Duration, bucketCap, kReport, kDirective int, rules string, extraOptions ...string) (*experimentCluster, error) {
	clk := newSimClock(time.Unix(1_700_000_000, 0).UTC())
	service := controller.New(experimentControllerConfig(syncInterval, kDirective), controller.Options{Clock: clk})
	client := newServiceControlClient(service)
	cluster := &experimentCluster{clock: clk, service: service, client: client}
	for i := 0; i < n; i++ {
		id := fmt.Sprintf("gateway-%d", i)
		cfg := buildGatewayConfig(id, n, syncInterval, bucketCap, kReport, rules, extraOptions...)
		source := newConfigSource(cfg)
		cluster.instances = append(cluster.instances, newSimInstance(clk, source.Read, client, id))
	}
	return cluster, nil
}

func (c *experimentCluster) syncAll() {
	for _, inst := range c.instances {
		inst.gateway.SyncOnce(context.Background())
	}
}

func (c *experimentCluster) request(instanceIndex int, ip string) int {
	return c.instances[instanceIndex].requestIP(ip, "/")
}

func heapAllocAfterGC() uint64 {
	runtime.GC()
	var stats runtime.MemStats
	runtime.ReadMemStats(&stats)
	return stats.HeapAlloc
}

// uniqueIPv4 maps a non-negative counter into a unique address in 10.0.0.0/8.
func uniqueIPv4(counter int) string {
	a := (counter >> 16) & 0xff
	b := (counter >> 8) & 0xff
	c := counter & 0xff
	return fmt.Sprintf("10.%d.%d.%d", a, b, c)
}
