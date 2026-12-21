package controlplane_test

import (
	"bytes"
	"context"
	"net"
	"sync"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/test/bufconn"
	"google.golang.org/protobuf/proto"

	"github.com/MikelGV/Rate-Limit/internal/controller"
	"github.com/MikelGV/Rate-Limit/internal/controlpb"
	"github.com/MikelGV/Rate-Limit/internal/controlplane"
	"github.com/MikelGV/Rate-Limit/internal/keytoken"
)

type recordingInterceptor struct {
	mu       sync.Mutex
	requests []*controlpb.ExchangeRequest
}

func (r *recordingInterceptor) unary(ctx context.Context, req any, info *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (any, error) {
	if exchangeReq, ok := req.(*controlpb.ExchangeRequest); ok {
		r.mu.Lock()
		r.requests = append(r.requests, proto.Clone(exchangeReq).(*controlpb.ExchangeRequest))
		r.mu.Unlock()
	}
	return handler(ctx, req)
}

func (r *recordingInterceptor) recorded() []*controlpb.ExchangeRequest {
	r.mu.Lock()
	defer r.mu.Unlock()
	out := make([]*controlpb.ExchangeRequest, len(r.requests))
	copy(out, r.requests)
	return out
}

func TestControlPlaneMessagesCarryKeyTokensNotRawIdentityValues(t *testing.T) {
	const (
		secret      = "shared-cluster-secret"
		rawIdentity = "ip:203.0.113.7"
		rawIP       = "203.0.113.7"
	)
	keyToken := keytoken.Derive([]byte(secret), rawIdentity)
	recorder := &recordingInterceptor{}

	lis := bufconn.Listen(1024 * 1024)
	service := controller.New(controller.Config{
		Mode:         controller.ModeApply,
		SyncInterval: time.Second,
		Token:        "bearer-secret",
	}, controller.Options{})
	server := grpc.NewServer(grpc.ChainUnaryInterceptor(
		controlplane.AuthUnaryInterceptor("bearer-secret"),
		recorder.unary,
	))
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

	client := controlplane.NewClient(controlpb.NewControlPlaneClient(conn), "bearer-secret")
	req := &controlpb.ExchangeRequest{
		InstanceId: "gateway-1",
		Report: &controlpb.Report{
			HotKeys: []*controlpb.HotKeyUsage{{
				RuleId:   "sustained-limit",
				KeyToken: keyToken,
				Allowed:  3,
				Rejected: 1,
			}},
		},
	}
	if _, err := client.Exchange(context.Background(), req); err != nil {
		t.Fatalf("Exchange returned error: %v", err)
	}

	recorded := recorder.recorded()
	if len(recorded) != 1 {
		t.Fatalf("recorded %d requests, want 1", len(recorded))
	}
	got := recorded[0]
	if got.GetInstanceId() != "gateway-1" {
		t.Fatalf("instance_id = %q, want gateway-1", got.GetInstanceId())
	}
	if len(got.GetReport().GetHotKeys()) != 1 {
		t.Fatalf("hot_keys = %d, want 1", len(got.GetReport().GetHotKeys()))
	}
	entry := got.GetReport().GetHotKeys()[0]
	if entry.GetKeyToken() != keyToken || entry.GetRuleId() != "sustained-limit" ||
		entry.GetAllowed() != 3 || entry.GetRejected() != 1 {
		t.Fatalf("recorded hot key = %+v", entry)
	}
	if entry.GetKeyToken() == rawIdentity {
		t.Fatalf("key token equals raw identity %q", rawIdentity)
	}

	encoded, err := proto.Marshal(got)
	if err != nil {
		t.Fatalf("proto.Marshal returned error: %v", err)
	}
	if !bytes.Contains(encoded, []byte(keyToken)) {
		t.Fatalf("encoded control-plane message does not contain key token")
	}
	if bytes.Contains(encoded, []byte(rawIdentity)) || bytes.Contains(encoded, []byte(rawIP)) {
		t.Fatalf("encoded control-plane message contains raw identity value")
	}
}
