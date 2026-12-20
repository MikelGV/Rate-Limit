package keytoken

import (
	"strings"
	"testing"
)

func TestDeriveIsDeterministicOpaqueAndSecretDependent(t *testing.T) {
	secretA := []byte("cluster-secret-a")
	secretB := []byte("cluster-secret-b")
	identityA := "ip:203.0.113.7"
	identityB := "user:alice"

	token := Derive(secretA, identityA)
	if token == "" {
		t.Fatal("Derive returned an empty token")
	}
	if token != Derive(secretA, identityA) {
		t.Fatalf("Derive is not deterministic: %q vs %q", token, Derive(secretA, identityA))
	}
	if token == Derive(secretB, identityA) {
		t.Errorf("different secrets produced the same token")
	}
	if token == Derive(secretA, identityB) {
		t.Errorf("different identity keys produced the same token")
	}
	for _, raw := range []string{"203.0.113.7", "ip:", "alice"} {
		if strings.Contains(token, raw) {
			t.Errorf("token %q contains raw identity fragment %q", token, raw)
		}
	}
	if !strings.Contains(token, strings.ToLower(token)) || strings.ContainsAny(token, " \n") {
		t.Errorf("token %q is not clean opaque hex", token)
	}

	truncated := Truncate(token)
	if len(truncated) != TruncatedLength {
		t.Fatalf("Truncate length = %d, want %d", len(truncated), TruncatedLength)
	}
	if !strings.HasPrefix(token, truncated) {
		t.Errorf("Truncate(%q) = %q, want prefix of token", token, truncated)
	}
	if truncated == token {
		t.Errorf("Truncate returned the full token")
	}
	if Truncate("short") != "short" {
		t.Errorf("Truncate changed a token shorter than the limit")
	}
}
