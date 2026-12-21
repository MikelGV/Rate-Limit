// Package controlplane holds the authenticated gRPC transport helpers shared by
// gateway instances and the controller.
package controlplane

import (
	"context"
	"crypto/subtle"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"

	"github.com/MikelGV/Rate-Limit/internal/controlpb"
)

const (
	// AuthorizationMetadataKey is the gRPC metadata key carrying the shared
	// bearer token.
	AuthorizationMetadataKey = "authorization"
	bearerPrefix             = "Bearer "
)

// BearerValue formats token as a bearer authorization metadata value.
func BearerValue(token string) string {
	return bearerPrefix + token
}

// AuthUnaryInterceptor rejects unauthenticated unary calls. An empty expected
// token rejects every call so a missing or invalid controller config cannot
// serve control-plane state.
func AuthUnaryInterceptor(token string) grpc.UnaryServerInterceptor {
	expected := []byte(BearerValue(token))
	return func(ctx context.Context, req any, info *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (any, error) {
		if token == "" {
			return nil, status.Error(codes.Unauthenticated, "unauthenticated")
		}
		md, ok := metadata.FromIncomingContext(ctx)
		if !ok {
			return nil, status.Error(codes.Unauthenticated, "unauthenticated")
		}
		authorized := false
		for _, value := range md.Get(AuthorizationMetadataKey) {
			if subtle.ConstantTimeCompare([]byte(value), expected) == 1 {
				authorized = true
			}
		}
		if !authorized {
			return nil, status.Error(codes.Unauthenticated, "unauthenticated")
		}
		return handler(ctx, req)
	}
}

// Client wraps the generated client with shared bearer-token metadata.
type Client struct {
	rpc   controlpb.ControlPlaneClient
	token string
}

// NewClient returns a control-plane client that authenticates every Exchange
// call with token.
func NewClient(rpc controlpb.ControlPlaneClient, token string) *Client {
	return &Client{rpc: rpc, token: token}
}

// Exchange sends one report/directive exchange authenticated with the shared
// bearer token.
func (c *Client) Exchange(ctx context.Context, req *controlpb.ExchangeRequest) (*controlpb.ExchangeResponse, error) {
	ctx = metadata.AppendToOutgoingContext(ctx, AuthorizationMetadataKey, BearerValue(c.token))
	return c.rpc.Exchange(ctx, req)
}
