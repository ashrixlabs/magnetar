package auth

import (
	"io"
	"log/slog"
	"testing"
)

func TestResolveAdminHashFailsWithoutCredentials(t *testing.T) {
	log := slog.New(slog.NewTextHandler(io.Discard, nil))
	env := func(m map[string]string) func(string) string { return func(k string) string { return m[k] } }

	if _, err := ResolveAdminHash(env(nil), log); err == nil {
		t.Fatal("startup must fail with no credentials")
	}
	if _, err := ResolveAdminHash(env(map[string]string{"MAGNETAR_ADMIN_PASSWORD": "short"}), log); err == nil {
		t.Fatal("startup must fail with a weak password")
	}
	if _, err := ResolveAdminHash(env(map[string]string{
		"MAGNETAR_ADMIN_PASSWORD_HASH": "garbage",
		"MAGNETAR_ADMIN_PASSWORD":      "correct horse battery",
	}), log); err == nil {
		t.Fatal("an invalid hash must not fall back to the plaintext password")
	}
}
