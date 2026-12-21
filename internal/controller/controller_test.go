package controller_test

import (
	"bytes"
	"context"
	"log/slog"
	"net"
	"os"
	"path/filepath"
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
)

type fakeClock struct {
	mu  sync.Mutex
	now time.Time
}

func newFakeClock() *fakeClock {
	return &fakeClock{now: time.Unix(1_700_000_000, 0).UTC()}
}

func (c *fakeClock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.now
}

func (c *fakeClock) Advance(d time.Duration) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.now = c.now.Add(d)
}

func TestParseConfigAndDefaults(t *testing.T) {
	defaults, err := controller.ParseConfig([]byte("{}\n"))
	if err != nil {
		t.Fatalf("ParseConfig defaults returned error: %v", err)
	}
	if defaults.Mode != controller.ModeOff || defaults.Listen != controller.DefaultListen || defaults.SyncInterval != controller.DefaultSyncInterval {
		t.Fatalf("defaults = %+v, want off/%s/%s", defaults, controller.DefaultListen, controller.DefaultSyncInterval)
	}

	configured, err := controller.ParseConfig([]byte(`
mode: apply
listen: 127.0.0.1:9999
token: shared-secret
sync_interval: 250ms
`))
	if err != nil {
		t.Fatalf("ParseConfig valid returned error: %v", err)
	}
	if configured.Mode != controller.ModeApply || configured.Listen != "127.0.0.1:9999" ||
		configured.Token != "shared-secret" || configured.SyncInterval != 250*time.Millisecond {
		t.Fatalf("configured = %+v", configured)
	}

	invalid := []string{
		"",
		"mode: unsafe\n",
		"mode: apply\n",
		"mode: observe\n",
		"mode: apply\ntoken: x\nsync_interval: soon\n",
		"mode: apply\ntoken: x\nsync_interval: 0s\n",
		"mode: apply\ntoken: x\nlisten: ''\n",
		"mode: apply\ntoken: x\nunknown_field: true\n",
	}
	for i, yamlConfig := range invalid {
		if _, err := controller.ParseConfig([]byte(yamlConfig)); err == nil {
			t.Errorf("invalid case %d: ParseConfig accepted %q", i, yamlConfig)
		}
	}
}

func TestLoadConfigMissingOrInvalidStaysOffAndLogsError(t *testing.T) {
	dir := t.TempDir()
	missing := filepath.Join(dir, "missing.yaml")
	invalid := filepath.Join(dir, "invalid.yaml")
	if err := os.WriteFile(invalid, []byte("mode: apply\n"), 0o600); err != nil {
		t.Fatalf("write invalid config: %v", err)
	}
	cases := []struct {
		name   string
		path   string
		reason string
	}{
		{name: "missing", path: missing, reason: "config_unavailable"},
		{name: "invalid", path: invalid, reason: "invalid_config"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			var logs bytes.Buffer
			cfg := controller.LoadConfig(tc.path, slog.New(slog.NewJSONHandler(&logs, nil)))
			if cfg.Mode != controller.ModeOff {
				t.Fatalf("Mode = %q, want off", cfg.Mode)
			}
			if cfg.Token != "" {
				t.Fatalf("Token = %q, want empty so unauthenticated calls are rejected", cfg.Token)
			}
			if cfg.Listen != controller.DefaultListen {
				t.Fatalf("Listen = %q, want %q", cfg.Listen, controller.DefaultListen)
			}
			if !strings.Contains(logs.String(), `"level":"ERROR"`) || !strings.Contains(logs.String(), `"reason":"`+tc.reason+`"`) {
				t.Fatalf("logs = %q, want ERROR with reason %q", logs.String(), tc.reason)
			}
		})
	}

	valid := filepath.Join(dir, "valid.yaml")
	if err := os.WriteFile(valid, []byte("mode: apply\ntoken: secret\n"), 0o600); err != nil {
		t.Fatalf("write valid config: %v", err)
	}
	cfg := controller.LoadConfig(valid, slog.New(slog.NewTextHandler(&bytes.Buffer{}, nil)))
	if cfg.Mode != controller.ModeApply || cfg.Token != "secret" {
		t.Fatalf("valid config = %+v, want apply/secret", cfg)
	}
}

func TestExchangeCountsInstancesSeenWithinThreeSyncIntervals(t *testing.T) {
	clk := newFakeClock()
	svc := controller.New(controller.Config{
		Mode:         controller.ModeApply,
		SyncInterval: time.Second,
		Token:        "secret",
	}, controller.Options{Clock: clk})
	ctx := context.Background()

	exchange := func(id string) *controlpb.ExchangeResponse {
		t.Helper()
		resp, err := svc.Exchange(ctx, &controlpb.ExchangeRequest{InstanceId: id, Report: &controlpb.Report{}})
		if err != nil {
			t.Fatalf("Exchange(%q) returned error: %v", id, err)
		}
		return resp
	}

	if n := exchange("a").GetInstanceCount(); n != 1 {
		t.Fatalf("N after a = %d, want 1", n)
	}
	clk.Advance(2 * time.Second)
	if n := exchange("b").GetInstanceCount(); n != 2 {
		t.Fatalf("N after b = %d, want 2", n)
	}
	// At 2s, a is still within 3 sync intervals.
	clk.Advance(2 * time.Second) // t=4s: a last seen at 0s (4s > 3s), b at 2s
	if n := exchange("b").GetInstanceCount(); n != 1 {
		t.Fatalf("N after a expires = %d, want 1", n)
	}
	// Scale out is visible on the next exchange.
	if n := exchange("c").GetInstanceCount(); n != 2 {
		t.Fatalf("N after scale out = %d, want 2", n)
	}
	// b was last seen at 4s; at 7.1s (3.1 intervals) it is expired.
	clk.Advance(3100 * time.Millisecond)
	if n := exchange("c").GetInstanceCount(); n != 1 {
		t.Fatalf("N after scale in = %d, want 1", n)
	}
	if resp := exchange("c"); len(resp.GetDirectives()) != 0 {
		t.Fatalf("walking skeleton directives = %v, want none", resp.GetDirectives())
	}
}

func TestExchangeAtExactlyThreeIntervalsIsLive(t *testing.T) {
	clk := newFakeClock()
	svc := controller.New(controller.Config{SyncInterval: time.Second}, controller.Options{Clock: clk})
	ctx := context.Background()
	if _, err := svc.Exchange(ctx, &controlpb.ExchangeRequest{InstanceId: "a"}); err != nil {
		t.Fatalf("initial exchange returned error: %v", err)
	}
	clk.Advance(3 * time.Second)
	resp, err := svc.Exchange(ctx, &controlpb.ExchangeRequest{InstanceId: "a"})
	if err != nil {
		t.Fatalf("exchange at boundary returned error: %v", err)
	}
	if resp.GetInstanceCount() != 1 {
		t.Fatalf("N at exactly 3 intervals = %d, want 1", resp.GetInstanceCount())
	}
}

func TestExchangeRejectsEmptyInstanceID(t *testing.T) {
	svc := controller.New(controller.Config{SyncInterval: time.Second}, controller.Options{Clock: newFakeClock()})
	for _, req := range []*controlpb.ExchangeRequest{nil, {}, {InstanceId: "   "}} {
		_, err := svc.Exchange(context.Background(), req)
		if status.Code(err) != codes.InvalidArgument {
			t.Fatalf("Exchange(%v) error = %v, want InvalidArgument", req, err)
		}
	}
}

func TestGRPCExchangeRejectsUnauthenticatedCalls(t *testing.T) {
	clk := newFakeClock()
	svc := controller.New(controller.Config{
		Mode:         controller.ModeApply,
		SyncInterval: time.Second,
		Token:        "shared-secret",
	}, controller.Options{Clock: clk})

	lis := bufconn.Listen(1024 * 1024)
	server := grpc.NewServer(grpc.UnaryInterceptor(controlplane.AuthUnaryInterceptor("shared-secret")))
	controlpb.RegisterControlPlaneServer(server, svc)
	go func() { _ = server.Serve(lis) }()
	t.Cleanup(func() {
		server.Stop()
		_ = lis.Close()
	})

	conn, err := grpc.NewClient("passthrough:///bufnet",
		grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) {
			return lis.DialContext(ctx)
		}),
		grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatalf("grpc.NewClient returned error: %v", err)
	}
	t.Cleanup(func() { _ = conn.Close() })

	rawClient := controlpb.NewControlPlaneClient(conn)
	ctx := context.Background()
	req := &controlpb.ExchangeRequest{InstanceId: "a", Report: &controlpb.Report{}}
	if _, err := rawClient.Exchange(ctx, req); status.Code(err) != codes.Unauthenticated {
		t.Fatalf("missing token error = %v, want Unauthenticated", err)
	}
	if _, err := controlplane.NewClient(rawClient, "wrong").Exchange(ctx, req); status.Code(err) != codes.Unauthenticated {
		t.Fatalf("wrong token error = %v, want Unauthenticated", err)
	}

	client := controlplane.NewClient(rawClient, "shared-secret")
	resp, err := client.Exchange(ctx, req)
	if err != nil {
		t.Fatalf("authenticated exchange returned error: %v", err)
	}
	if resp.GetInstanceCount() != 1 {
		t.Fatalf("authenticated N = %d, want 1", resp.GetInstanceCount())
	}
}

func TestServerWithEmptyTokenRejectsEveryCall(t *testing.T) {
	svc := controller.New(controller.DefaultConfig(), controller.Options{Clock: newFakeClock()})
	lis := bufconn.Listen(1024 * 1024)
	server := grpc.NewServer(grpc.UnaryInterceptor(controlplane.AuthUnaryInterceptor("")))
	controlpb.RegisterControlPlaneServer(server, svc)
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
	client := controlplane.NewClient(controlpb.NewControlPlaneClient(conn), "")
	if _, err := client.Exchange(context.Background(), &controlpb.ExchangeRequest{InstanceId: "a"}); status.Code(err) != codes.Unauthenticated {
		t.Fatalf("empty-token server error = %v, want Unauthenticated", err)
	}
}
