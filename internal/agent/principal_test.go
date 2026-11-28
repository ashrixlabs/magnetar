package agent

import (
	"context"
	"testing"
)

func TestContextWithPrincipal(t *testing.T) {
	expected := Principal{
		AgentID: "agent-123",
	}

	ctx := ContextWithPrincipal(
		context.Background(),
		expected,
	)

	actual, err := PrincipalFromContext(ctx)
	if err != nil {
		t.Fatalf("retrieve principal: %v", err)
	}

	if actual.AgentID != expected.AgentID {
		t.Fatalf(
			"expected agent ID %q, got %q",
			expected.AgentID,
			actual.AgentID,
		)
	}
}

func TestPrincipalFromContext_MissingPrincipal(t *testing.T) {
	_, err := PrincipalFromContext(context.Background())

	if err != ErrPrincipalNotFound {
		t.Fatalf(
			"expected ErrPrincipalNotFound, got %v",
			err,
		)
	}
}

func TestPrincipalFromContext_EmptyAgentID(t *testing.T) {
	ctx := ContextWithPrincipal(
		context.Background(),
		Principal{},
	)

	_, err := PrincipalFromContext(ctx)

	if err != ErrPrincipalNotFound {
		t.Fatalf(
			"expected ErrPrincipalNotFound, got %v",
			err,
		)
	}
}

func TestContextWithPrincipal_DoesNotModifyParentContext(t *testing.T) {
	parent := context.Background()

	child := ContextWithPrincipal(
		parent,
		Principal{AgentID: "agent-123"},
	)

	if _, err := PrincipalFromContext(parent); err == nil {
		t.Fatal("parent context should not contain principal")
	}

	principal, err := PrincipalFromContext(child)
	if err != nil {
		t.Fatalf("retrieve child principal: %v", err)
	}

	if principal.AgentID != "agent-123" {
		t.Fatalf("unexpected agent ID: %s", principal.AgentID)
	}
}
