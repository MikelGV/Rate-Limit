package controller_test

import (
	"context"
	"fmt"
	"math"
	"math/rand"
	"net"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/test/bufconn"

	"github.com/MikelGV/Rate-Limit/internal/controller"
	"github.com/MikelGV/Rate-Limit/internal/controlpb"
	"github.com/MikelGV/Rate-Limit/internal/controlplane"
)

func newGRPCControllerClient(t *testing.T, svc *controller.Service, token string) *controlplane.Client {
	t.Helper()
	lis := bufconn.Listen(1024 * 1024)
	server := grpc.NewServer(grpc.UnaryInterceptor(controlplane.AuthUnaryInterceptor(token)))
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
	return controlplane.NewClient(controlpb.NewControlPlaneClient(conn), token)
}

func TestPropertyComputedSharesSumToOneAndRespectFloor(t *testing.T) {
	const seeds = 25
	const token = "property-token"

	for seed := int64(0); seed < seeds; seed++ {
		rng := rand.New(rand.NewSource(seed))
		n := 1 + rng.Intn(8)
		shareFloor := 0.01 + rng.Float64()*0.99
		clk := newFakeClock()
		svc := controller.New(controller.Config{
			Mode:                  controller.ModeApply,
			SyncInterval:          time.Second,
			Token:                 token,
			KDirective:            100,
			ShareFloor:            shareFloor,
			DirectiveTTLIntervals: 3,
			EWMAIntervals:         3,
		}, controller.Options{Clock: clk})
		client := newGRPCControllerClient(t, svc, token)
		exchange := func(instanceID string, keys ...*controlpb.HotKeyUsage) *controlpb.ExchangeResponse {
			resp, err := client.Exchange(context.Background(), &controlpb.ExchangeRequest{
				InstanceId: instanceID,
				Report:     &controlpb.Report{HotKeys: keys},
			})
			if err != nil {
				t.Fatalf("seed %d: Exchange(%q) returned error: %v", seed, instanceID, err)
			}
			return resp
		}

		instances := make([]string, n)
		for i := 0; i < n; i++ {
			instances[i] = fmt.Sprintf("instance-%d", i)
			demand := uint64(rng.Intn(101))
			exchange(instances[i], hotKey("sustained", "property-key", demand, 0))
		}

		sum := 0.0
		minShare := 1.0
		for _, instanceID := range instances {
			// Empty reports at the same clock time keep demand and N fixed
			// while exposing the share computed for this instance.
			resp := exchange(instanceID)
			share, ok := findDirectiveShare(resp, "property-key")
			if !ok {
				t.Fatalf("seed %d: no directive for %s", seed, instanceID)
			}
			sum += share
			if share < minShare {
				minShare = share
			}
		}

		if math.Abs(sum-1) > 1e-9 {
			t.Fatalf("seed %d: shares sum = %v, want 1", seed, sum)
		}
		floor := shareFloor / float64(n)
		if minShare < floor-1e-9 {
			t.Fatalf("seed %d: min share = %v, want >= floor %v (n=%d floor_fraction=%v)", seed, minShare, floor, n, shareFloor)
		}
	}
}
