package gateway

import (
	"errors"
	"net/http"
	"strings"
)

// Credentials are the identity values attached to a request after successful
// credential validation. An empty field means the request did not present that
// identity.
type Credentials struct {
	User   string
	APIKey string
}

// ErrInvalidCredentials indicates that presented credentials failed validation.
var ErrInvalidCredentials = errors.New("invalid credentials")

// Validator validates request credentials. A request without credentials
// returns empty Credentials and a nil error. Present but invalid credentials
// return an error, and no identity keys are attached to the request.
type Validator interface {
	Validate(r *http.Request) (Credentials, error)
}

// StubValidator is a placeholder validator that trusts well-formed gateway
// headers: a Bearer token becomes the user identity and X-API-Key becomes the
// API-key identity. An API key without a separate user identity is treated as
// its own user principal. Replace it with real credential validation in
// production.
type StubValidator struct{}

func (StubValidator) Validate(r *http.Request) (Credentials, error) {
	var credentials Credentials
	if authorization := strings.TrimSpace(r.Header.Get("Authorization")); authorization != "" {
		scheme, token, ok := strings.Cut(authorization, " ")
		token = strings.TrimSpace(token)
		if !ok || !strings.EqualFold(scheme, "Bearer") || token == "" {
			return Credentials{}, ErrInvalidCredentials
		}
		credentials.User = token
	}
	if apiKey := strings.TrimSpace(r.Header.Get("X-API-Key")); apiKey != "" {
		credentials.APIKey = apiKey
		if credentials.User == "" {
			credentials.User = apiKey
		}
	}
	return credentials, nil
}
