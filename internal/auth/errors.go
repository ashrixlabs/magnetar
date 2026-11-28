
package auth

import "errors"

var (
	ErrInvalidCredential = errors.New("invalid credential")
	ErrUnauthenticated   = errors.New("unauthenticated")
	ErrAgentDisabled     = errors.New("agent disabled")
)
