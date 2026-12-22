package gateway_test

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/MikelGV/Rate-Limit/internal/controlpb"
	"github.com/MikelGV/Rate-Limit/internal/gateway"
)

func TestConcurrentSingleAndMultiKeyRequestsStayBounded(t *testing.T) {
	sys := newTestSystem(t, `
rules:
  - id: ip-rule
    identity: ip
    capacity: 10
    refill_rate: 1
    scope: local
  - id: user-rule
    identity: user
    capacity: 10
    refill_rate: 1
    scope: local
  - id: apikey-rule
    identity: apikey
    capacity: 10
    refill_rate: 1
    scope: local
`)

	const capacity = 10
	const workers = 16
	const iterations = 200
	var singleAllowed, multiAllowed int64
	var wg sync.WaitGroup
	errs := make(chan error, workers)

	for worker := 0; worker < workers; worker++ {
		wg.Add(1)
		go func(worker int) {
			defer wg.Done()
			for i := 0; i < iterations; i++ {
				req := httptest.NewRequest(http.MethodGet, "/resource", nil)
				multi := (worker+i)%2 == 1
				if multi {
					req.RemoteAddr = "203.0.113.2:12345"
					req.Header.Set("Authorization", "Bearer alice")
					req.Header.Set("X-API-Key", "api-key-1")
				} else {
					req.RemoteAddr = "203.0.113.1:12345"
				}
				rec := httptest.NewRecorder()
				sys.handler.ServeHTTP(rec, req)
				switch rec.Code {
				case http.StatusOK:
					if multi {
						atomic.AddInt64(&multiAllowed, 1)
					} else {
						atomic.AddInt64(&singleAllowed, 1)
					}
				case http.StatusTooManyRequests:
					if rec.Header().Get("Retry-After") == "" {
						errs <- fmt.Errorf("429 response is missing Retry-After")
						return
					}
				default:
					errs <- fmt.Errorf("status = %d, want 200 or 429", rec.Code)
					return
				}
				for _, header := range []string{"RateLimit-Limit", "RateLimit-Remaining", "RateLimit-Reset"} {
					if rec.Header().Get(header) == "" {
						errs <- fmt.Errorf("response missing %s", header)
						return
					}
				}
			}
		}(worker)
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Fatalf("concurrent gateway request failed: %v", err)
	}

	if got := atomic.LoadInt64(&singleAllowed); got != capacity {
		t.Fatalf("single-key allowed = %d, want exactly %d at a fixed clock", got, capacity)
	}
	if got := atomic.LoadInt64(&multiAllowed); got != capacity {
		t.Fatalf("multi-key allowed = %d, want exactly %d at a fixed clock", got, capacity)
	}
	if got := sys.gateway.Stats().FailOpenTotal; got != 0 {
		t.Fatalf("fail-open total = %d, want 0", got)
	}
}

func TestConcurrentRequestsAndDirectiveUpdates(t *testing.T) {
	var exchangeCalls atomic.Int64
	client := controlFunc(func(ctx context.Context, req *controlpb.ExchangeRequest) (*controlpb.ExchangeResponse, error) {
		call := exchangeCalls.Add(1)
		directives := make([]*controlpb.Directive, 0, 4)
		for i := 1; i <= 4; i++ {
			share := 0.25 * float64(1+(call+int64(i))%4)
			directives = append(directives, &controlpb.Directive{
				RuleId:    "sustained",
				KeyToken:  hotKeyToken(fmt.Sprintf("ip:203.0.113.%d", i)),
				Share:     share,
				TtlMillis: 5000,
			})
		}
		return &controlpb.ExchangeResponse{InstanceCount: 2, Directives: directives}, nil
	})

	sys := newTestSystemWithOptions(t, globalRuleConfig, gateway.Options{ControlPlane: client})

	const workers = 8
	const iterations = 200
	var wg sync.WaitGroup
	errs := make(chan error, workers+1)

	wg.Add(1)
	go func() {
		defer wg.Done()
		for i := 0; i < 100; i++ {
			sys.gateway.SyncOnce(context.Background())
			sys.clock.Advance(100 * time.Millisecond)
		}
	}()

	for worker := 0; worker < workers; worker++ {
		wg.Add(1)
		go func(worker int) {
			defer wg.Done()
			for i := 0; i < iterations; i++ {
				req := httptest.NewRequest(http.MethodGet, "/", nil)
				req.RemoteAddr = fmt.Sprintf("203.0.113.%d:12345", (worker+i)%4+1)
				rec := httptest.NewRecorder()
				sys.handler.ServeHTTP(rec, req)
				if rec.Code != http.StatusOK && rec.Code != http.StatusTooManyRequests {
					errs <- fmt.Errorf("status = %d, want 200 or 429", rec.Code)
					return
				}
				if rec.Code == http.StatusTooManyRequests && rec.Header().Get("Retry-After") == "" {
					errs <- fmt.Errorf("429 response is missing Retry-After")
					return
				}
			}
		}(worker)
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Fatalf("concurrent gateway request failed: %v", err)
	}
	if got := sys.gateway.Stats().FailOpenTotal; got != 0 {
		t.Fatalf("fail-open total = %d, want 0", got)
	}
	if got := sys.gateway.Stats().ActiveBuckets; got < 1 || got > 4 {
		t.Fatalf("active buckets = %d, want within [1, 4]", got)
	}
	if exchangeCalls.Load() == 0 {
		t.Fatalf("directive exchange never ran")
	}
}
