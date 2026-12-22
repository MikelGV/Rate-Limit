package gateway_test

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

func TestResponsesUseIETFHeaderNamesOnly(t *testing.T) {
	sys := newTestSystem(t, singleRuleConfig)
	allowed := sys.requestFrom("203.0.113.7", "/login")
	_ = sys.requestFrom("203.0.113.7", "/login")
	rejected := sys.requestFrom("203.0.113.7", "/login")
	if allowed.Code != http.StatusOK || rejected.Code != http.StatusTooManyRequests {
		t.Fatalf("statuses = %d/%d, want 200/429", allowed.Code, rejected.Code)
	}

	forbidden := []string{
		"X-RateLimit-Limit",
		"X-RateLimit-Remaining",
		"X-RateLimit-Reset",
		"X-RateLimit-Retry-After",
		"RateLimit-Policy",
	}
	for _, rec := range []*httptest.ResponseRecorder{allowed, rejected} {
		for _, header := range forbidden {
			if values := rec.Header().Values(header); len(values) != 0 {
				t.Errorf("response unexpectedly sent %s: %v", header, values)
			}
		}
		for _, header := range []string{"RateLimit-Limit", "RateLimit-Remaining", "RateLimit-Reset"} {
			if got := rec.Header().Get(header); got == "" {
				t.Errorf("response missing %s", header)
			}
		}
	}
	if got := rejected.Body.String(); strings.Contains(got, "login-burst") || strings.Contains(got, "203.0.113.7") {
		t.Fatalf("429 body leaked rule or identity details: %q", got)
	}
}

func TestUnauthorizedResponseContract(t *testing.T) {
	sys := newTestSystem(t, singleRuleConfig)
	rec := sys.request(http.MethodGet, "/login", "203.0.113.7:12345", map[string]string{
		"Authorization": "Basic abc",
	})
	if rec.Code != http.StatusUnauthorized {
		t.Fatalf("status = %d, want 401", rec.Code)
	}
	if got := rec.Header().Get("Content-Type"); !strings.HasPrefix(got, "application/json") {
		t.Errorf("Content-Type = %q, want application/json", got)
	}
	if got, want := rec.Body.String(), `{"error":"unauthorized"}`; got != want {
		t.Errorf("body = %q, want %q", got, want)
	}
	for _, header := range []string{"RateLimit-Limit", "RateLimit-Remaining", "RateLimit-Reset", "Retry-After"} {
		if got := rec.Header().Get(header); got != "" {
			t.Errorf("401 %s = %q, want empty", header, got)
		}
	}
}

func TestUnmatchedRuleAndMissingIdentityOmitRateLimitHeaders(t *testing.T) {
	t.Run("unmatched path", func(t *testing.T) {
		sys := newTestSystem(t, singleRuleConfig)
		rec := sys.requestFrom("203.0.113.7", "/other")
		assertPassedWithoutRateLimitHeaders(t, rec)
	})

	t.Run("missing identity type", func(t *testing.T) {
		sys := newTestSystem(t, `
rules:
  - id: user-rule
    identity: user
    capacity: 1
    refill_rate: 1
    scope: local
`)
		rec := sys.requestFrom("203.0.113.7", "/resource")
		assertPassedWithoutRateLimitHeaders(t, rec)
	})
}

func assertPassedWithoutRateLimitHeaders(t *testing.T, rec *httptest.ResponseRecorder) {
	t.Helper()
	if rec.Code != http.StatusOK || rec.Body.String() != "upstream" {
		t.Fatalf("status=%d body=%q, want 200 upstream", rec.Code, rec.Body.String())
	}
	for _, header := range []string{"RateLimit-Limit", "RateLimit-Remaining", "RateLimit-Reset", "Retry-After"} {
		if got := rec.Header().Get(header); got != "" {
			t.Errorf("%s = %q, want empty", header, got)
		}
	}
}
