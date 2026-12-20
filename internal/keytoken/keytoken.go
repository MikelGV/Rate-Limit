// Package keytoken derives opaque, non-reversible tokens from identity keys.
//
// A key token is an HMAC-SHA256 of the identity key using the shared cluster
// secret. It is deterministic for a given secret, so instances can correlate
// the same identity across the cluster without revealing the raw value.
package keytoken

import (
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
)

// TruncatedLength is the number of leading hex characters kept in logs.
// Sixteen hex characters (64 bits) are enough for per-offender correlation
// without carrying the full token into every log line.
const TruncatedLength = 16

// Derive returns the full hex-encoded HMAC-SHA256 key token for identityKey.
func Derive(secret []byte, identityKey string) string {
	mac := hmac.New(sha256.New, secret)
	_, _ = mac.Write([]byte(identityKey))
	return hex.EncodeToString(mac.Sum(nil))
}

// Truncate returns the log-safe prefix of a key token.
func Truncate(token string) string {
	if len(token) <= TruncatedLength {
		return token
	}
	return token[:TruncatedLength]
}
