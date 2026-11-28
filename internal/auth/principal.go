
package auth

import (
	"context"
	"errors"
)

var ErrPrincipalNotFound = errors.New("authenticated principal not found")

type Principal struct {
	AgentID string
}

type principalContextKey struct{}

func ContextWithPrincipal(
	ctx context.Context,
	principal Principal,
) context.Context {
	return context.WithValue(ctx, principalContextKey{}, principal)
}

func PrincipalFromContext(ctx context.Context) (Principal, error) {
	principal, ok := ctx.Value(principalContextKey{}).(Principal)
	if !ok {
		return Principal{}, ErrPrincipalNotFound
	}

	if principal.AgentID == "" {
		return Principal{}, ErrPrincipalNotFound
	}

	return principal, nil
}
