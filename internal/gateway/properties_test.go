package gateway_test

import (
	"fmt"
	"math"
	"math/rand"
	"net/http"
	"strconv"
	"testing"
	"time"
)

func propertyProbeConfig(capacity int, refillRate float64) string {
	return fmt.Sprintf(`
rules:
  - id: probe
    identity: ip
    capacity: %d
    refill_rate: %s
    scope: local
`, capacity, strconv.FormatFloat(refillRate, 'f', 6, 64))
}

func headerInt(t *testing.T, rec interface{ Header() http.Header }, name string) int {
	t.Helper()
	raw := rec.Header().Get(name)
	if raw == "" {
		t.Fatalf("response missing %s", name)
	}
	value, err := strconv.Atoi(raw)
	if err != nil {
		t.Fatalf("%s = %q, want integer", name, raw)
	}
	return value
}

func TestPropertyAllowedBoundAndHeaderTokenRange(t *testing.T) {
	const seeds = 25
	const stepsPerSeed = 150

	for seed := int64(0); seed < seeds; seed++ {
		rng := rand.New(rand.NewSource(seed))
		capacity := 1 + rng.Intn(20)
		refillRate := 0.1 + rng.Float64()*5
		sys := newTestSystem(t, propertyProbeConfig(capacity, refillRate))
		start := sys.clock.Now()
		allowed := 0

		for step := 0; step < stepsPerSeed; step++ {
			if rng.Intn(3) == 0 {
				sys.clock.Advance(time.Duration(rng.Intn(2500)) * time.Millisecond)
			}
			rec := sys.requestFrom("203.0.113.7", "/resource")
			switch rec.Code {
			case http.StatusOK:
				allowed++
				if got := headerInt(t, rec, "RateLimit-Limit"); got != capacity {
					t.Fatalf("seed %d step %d: RateLimit-Limit = %d, want %d", seed, step, got, capacity)
				}
				remaining := headerInt(t, rec, "RateLimit-Remaining")
				if remaining < 0 || remaining > capacity {
					t.Fatalf("seed %d step %d: RateLimit-Remaining = %d, want within [0, %d]", seed, step, remaining, capacity)
				}
				if reset := headerInt(t, rec, "RateLimit-Reset"); reset < 0 {
					t.Fatalf("seed %d step %d: RateLimit-Reset = %d, want >= 0", seed, step, reset)
				}
				if got := rec.Header().Get("Retry-After"); got != "" {
					t.Fatalf("seed %d step %d: allowed Retry-After = %q, want empty", seed, step, got)
				}
			case http.StatusTooManyRequests:
				if got := rec.Header().Get("RateLimit-Remaining"); got != "0" {
					t.Fatalf("seed %d step %d: rejected RateLimit-Remaining = %q, want 0", seed, step, got)
				}
				if retry := headerInt(t, rec, "Retry-After"); retry < 1 {
					t.Fatalf("seed %d step %d: Retry-After = %d, want >= 1", seed, step, retry)
				}
				if reset := headerInt(t, rec, "RateLimit-Reset"); reset < 1 {
					t.Fatalf("seed %d step %d: Reset = %d, want >= 1", seed, step, reset)
				}
			default:
				t.Fatalf("seed %d step %d: status = %d, want 200 or 429", seed, step, rec.Code)
			}
		}

		elapsed := sys.clock.Now().Sub(start).Seconds()
		bound := float64(capacity) + refillRate*elapsed
		if float64(allowed) > bound+1e-6 {
			t.Fatalf("seed %d: allowed = %d over %.6fs, want <= capacity + refill_rate * T = %v", seed, allowed, elapsed, bound)
		}
	}
}

func TestPropertyRefillNeverExceedsCapacity(t *testing.T) {
	const seeds = 15

	for seed := int64(0); seed < seeds; seed++ {
		rng := rand.New(rand.NewSource(seed))
		capacity := 1 + rng.Intn(20)
		refillRate := 0.25 + rng.Float64()*4
		sys := newTestSystem(t, propertyProbeConfig(capacity, refillRate))
		refillWindow := time.Duration(math.Ceil(float64(capacity)/refillRate))*time.Second + time.Second

		for round := 0; round < 4; round++ {
			sys.clock.Advance(refillWindow)
			allowed := 0
			for i := 0; i < capacity+5; i++ {
				rec := sys.requestFrom("203.0.113.7", "/resource")
				switch rec.Code {
				case http.StatusOK:
					allowed++
					remaining := headerInt(t, rec, "RateLimit-Remaining")
					if remaining < 0 || remaining > capacity {
						t.Fatalf("seed %d round %d: RateLimit-Remaining = %d, want within [0, %d]", seed, round, remaining, capacity)
					}
				case http.StatusTooManyRequests:
					if remaining := headerInt(t, rec, "RateLimit-Remaining"); remaining != 0 {
						t.Fatalf("seed %d round %d: rejected remaining = %d, want 0", seed, round, remaining)
					}
				default:
					t.Fatalf("seed %d round %d: status = %d, want 200 or 429", seed, round, rec.Code)
				}
			}
			if allowed != capacity {
				t.Fatalf("seed %d round %d: instantaneous burst after idle allowed %d, want exactly capacity %d", seed, round, allowed, capacity)
			}
		}
	}
}

func TestPropertyRejectedRequestLeavesTokenStateUnchanged(t *testing.T) {
	const seeds = 25

	for seed := int64(0); seed < seeds; seed++ {
		rng := rand.New(rand.NewSource(seed))
		emptyCapacity := 2 + rng.Intn(5)
		otherCapacity := emptyCapacity + 1 + rng.Intn(emptyCapacity)
		emptyRate := 1 + rng.Float64()*5
		otherRate := 0.001 + rng.Float64()*0.05
		config := fmt.Sprintf(`
rules:
  - id: draining
    identity: ip
    capacity: %d
    refill_rate: %s
    scope: local
  - id: other
    identity: ip
    capacity: %d
    refill_rate: %s
    scope: local
`, emptyCapacity, strconv.FormatFloat(emptyRate, 'f', 6, 64),
			otherCapacity, strconv.FormatFloat(otherRate, 'f', 6, 64))

		subject := newTestSystem(t, config)
		control := newTestSystem(t, config)

		// Drain only the first rule; the second rule still holds tokens.
		for i := 0; i < emptyCapacity; i++ {
			if rec := subject.requestFrom("203.0.113.7", "/resource"); rec.Code != http.StatusOK {
				t.Fatalf("seed %d: drain request %d status = %d, want 200", seed, i+1, rec.Code)
			}
			if rec := control.requestFrom("203.0.113.7", "/resource"); rec.Code != http.StatusOK {
				t.Fatalf("seed %d: control drain request %d status = %d, want 200", seed, i+1, rec.Code)
			}
		}

		// The subject sees a rejection; the control does not.
		if rec := subject.requestFrom("203.0.113.7", "/resource"); rec.Code != http.StatusTooManyRequests {
			t.Fatalf("seed %d: expected rejection status = %d, want 429", seed, rec.Code)
		}

		// Wait long enough for the drained rule to refill to full. The next
		// allowed response reports the other rule's bucket, so any token spent
		// by the rejected request would make subject and control diverge.
		wait := time.Duration(math.Ceil(float64(emptyCapacity)/emptyRate*1000))*time.Millisecond + time.Millisecond
		subject.clock.Advance(wait)
		control.clock.Advance(wait)

		subjectRec := subject.requestFrom("203.0.113.7", "/resource")
		controlRec := control.requestFrom("203.0.113.7", "/resource")
		if subjectRec.Code != http.StatusOK || controlRec.Code != http.StatusOK {
			t.Fatalf("seed %d: statuses after rejection = %d/%d, want 200/200", seed, subjectRec.Code, controlRec.Code)
		}
		if limit := headerInt(t, subjectRec, "RateLimit-Limit"); limit != otherCapacity {
			t.Fatalf("seed %d: selected bucket limit = %d, want other capacity %d", seed, limit, otherCapacity)
		}
		for _, header := range []string{"RateLimit-Limit", "RateLimit-Remaining", "RateLimit-Reset", "Retry-After"} {
			if subjectValue := subjectRec.Header().Get(header); subjectValue != controlRec.Header().Get(header) {
				t.Fatalf("seed %d: %s after rejection = %q, without rejection = %q", seed, header, subjectValue, controlRec.Header().Get(header))
			}
		}
	}
}
