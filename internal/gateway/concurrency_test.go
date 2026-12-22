package gateway_test

import (
	"context"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/MikelGV/Rate-Limit/internal/controlpb"
	"github.com/MikelGV/Rate-Limit/internal/gateway"
)

func TestConcurrentRequestsAndDirectiveUpdates(t *testing.T) {
	clk := newFakeClock(time.Unix(1_700_000_000, 0).UTC())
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

	gw := gateway.New(gateway.Options{
		Clock:        clk,
		ConfigSource: func() ([]byte, error) { return []byte(globalRuleConfig), nil },
		Logger:       slog.New(slog.NewJSONHandler(io.Discard, nil)),
		ControlPlane: client,
	})
	handler := gw.Wrap(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
	}))

	const workers = 8
	const iterations = 200
	var wg sync.WaitGroup
	errs := make(chan error, workers+1)

	wg.Add(1)
	go func() {
		defer wg.Done()
		for i := 0; i < 100; i++ {
			gw.SyncOnce(context.Background())
			clk.Advance(100 * time.Millisecond)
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
				handler.ServeHTTP(rec, req)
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
	if got := gw.Stats().FailOpenTotal; got != 0 {
		t.Fatalf("fail-open total = %d, want 0", got)
	}
	if got := gw.Stats().ActiveBuckets; got < 1 || got > 4 {
		t.Fatalf("active buckets = %d, want within [1, 4]", got)
	}
	if exchangeCalls.Load() == 0 {
		t.Fatalf("directive exchange never ran")
	}
}
