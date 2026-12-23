package transport

import (
	"context"
	"errors"
	"strings"
)

type bearerCredentials struct {
	token  string
	secure bool
}

func newBearerCredentials(token string, secure bool) (*bearerCredentials, error) {
	token = strings.TrimSpace(token)
	if token == "" {
		return nil, errors.New("authorization token is required")
	}

	return &bearerCredentials{
		token:  token,
		secure: secure,
	}, nil
}

func (b *bearerCredentials) GetRequestMetadata(context.Context, ...string) (map[string]string, error) {
	return map[string]string{"authorization": "Bearer " + b.token}, nil
}

func (b *bearerCredentials) RequireTransportSecurity() bool {
	return b.secure
}
