package agent

import "errors"

var (
	ErrInvalidCredential = errors.New("invalid credential")
	ErrUnauthenticated   = errors.New("unauthenticated")
	ErrAgentDisabled     = errors.New("agent disabled")
	ErrAgentExpired     = errors.New("credential expired disabled")
 ErrPrincipalNotFound = errors.New("authenticated principal not found")

)
