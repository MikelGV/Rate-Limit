package controller_test

import (
	"fmt"
	"math"
	"math/rand"
	"testing"
	"time"

	"github.com/MikelGV/Rate-Limit/internal/controller"
)

func TestPropertyComputedSharesSumToOneAndRespectFloor(t *testing.T) {
	const seeds = 30

	for seed := int64(0); seed < seeds; seed++ {
		rng := rand.New(rand.NewSource(seed))
		n := 1 + rng.Intn(8)
		shareFloor := 0.01 + rng.Float64()*0.99
		clk := newFakeClock()
		svc := controller.New(controller.Config{
			Mode:                  controller.ModeApply,
			SyncInterval:          time.Second,
			KDirective:            100,
			ShareFloor:            shareFloor,
			DirectiveTTLIntervals: 3,
			EWMAIntervals:         3,
		}, controller.Options{Clock: clk})

		instances := make([]string, n)
		for i := 0; i < n; i++ {
			instances[i] = fmt.Sprintf("instance-%d", i)
			demand := uint64(rng.Intn(101))
			exchangeHotKeys(t, svc, instances[i], hotKey("sustained", "property-key", demand, 0))
		}

		sum := 0.0
		minShare := 1.0
		for _, instanceID := range instances {
			// Empty reports at the same clock time keep demand and N fixed
			// while exposing the share computed for this instance.
			resp := exchangeHotKeys(t, svc, instanceID)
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
