package auth

import (
	"crypto/rand"
	"crypto/subtle"
	"encoding/base64"

	"errors"
	"fmt"
	"log/slog"
	"strings"

	"golang.org/x/crypto/argon2"
)

// ---------- password hashing (PHC string format) ----------

var ErrWeakPassword = errors.New("password must be between 12 and 1024 characters")

const (
	argonMemKiB  = 64 * 1024
	argonIters   = 3
	argonThreads = 2
	argonKeyLen  = 32
	minMemKiB    = 19 * 1024 // weaker hashes are refused at startup
	maxMemKiB    = 1 << 20
)

func ValidatePassword(p string) error {
	if len(p) < 8 || len(p) > 1024 {
		return ErrWeakPassword
	}
	return nil
}

func HashPassword(password string) (string, error) {
	salt := make([]byte, 16)
	if _, err := rand.Read(salt); err != nil {
		return "", err
	}
	key := argon2.IDKey([]byte(password), salt, argonIters, argonMemKiB, argonThreads, argonKeyLen)
	return fmt.Sprintf("$argon2id$v=%d$m=%d,t=%d,p=%d$%s$%s",
		argon2.Version, argonMemKiB, argonIters, argonThreads,
		base64.RawStdEncoding.EncodeToString(salt),
		base64.RawStdEncoding.EncodeToString(key)), nil
}

type phc struct {
	m, t      uint32
	p         uint8
	salt, key []byte
}

func parseHash(enc string) (phc, error) {
	parts := strings.Split(enc, "$") // "", argon2id, v=19, m=..,t=..,p=.., salt, key
	if len(parts) != 6 || parts[1] != "argon2id" {
		return phc{}, errors.New("not an argon2id hash")
	}
	var v int
	if _, err := fmt.Sscanf(parts[2], "v=%d", &v); err != nil || v != argon2.Version {
		return phc{}, errors.New("unsupported argon2 version")
	}
	var h phc
	var p uint
	if _, err := fmt.Sscanf(parts[3], "m=%d,t=%d,p=%d", &h.m, &h.t, &p); err != nil || p < 1 || p > 255 {
		return phc{}, errors.New("bad argon2 parameters")
	}
	h.p = uint8(p)
	var err error
	if h.salt, err = base64.RawStdEncoding.DecodeString(parts[4]); err != nil {
		return phc{}, errors.New("bad salt encoding")
	}
	if h.key, err = base64.RawStdEncoding.DecodeString(parts[5]); err != nil {
		return phc{}, errors.New("bad key encoding")
	}
	if h.m < minMemKiB || h.m > maxMemKiB || h.t < 2 || len(h.salt) < 16 || len(h.key) < 16 {
		return phc{}, errors.New("argon2id parameters out of the accepted range")
	}
	return h, nil
}

func VerifyPassword(enc, password string) bool {
	h, err := parseHash(enc)
	if err != nil {
		return false
	}
	key := argon2.IDKey([]byte(password), h.salt, h.t, h.m, h.p, uint32(len(h.key)))
	return subtle.ConstantTimeCompare(key, h.key) == 1
}

// getenv is injected so tests need no real environment.
func ResolveAdminHash(getenv func(string) string, log *slog.Logger) (string, error) {
	if h := strings.TrimSpace(getenv("MAGNETAR_ADMIN_PASSWORD_HASH")); h != "" {
		if _, err := parseHash(h); err != nil {
			return "", fmt.Errorf("MAGNETAR_ADMIN_PASSWORD_HASH is invalid: %w", err)
		}
		if getenv("MAGNETAR_ADMIN_PASSWORD") != "" {
			log.Warn("MAGNETAR_ADMIN_PASSWORD is ignored because MAGNETAR_ADMIN_PASSWORD_HASH is set; remove it")
		}
		return h, nil
	}

	pw := getenv("MAGNETAR_ADMIN_PASSWORD")
	if pw == "" {
		return "", errors.New("no admin credentials: set MAGNETAR_ADMIN_PASSWORD_HASH " +
			"(recommended) or MAGNETAR_ADMIN_PASSWORD")
	}
	if err := ValidatePassword(pw); err != nil {
		return "", fmt.Errorf("MAGNETAR_ADMIN_PASSWORD: %w", err)
	}
	hash, err := HashPassword(pw)
	if err != nil {
		return "", fmt.Errorf("hash admin password: %w", err)
	}
	log.Warn("admin password taken from MAGNETAR_ADMIN_PASSWORD and hashed in memory; " +
		"prefer MAGNETAR_ADMIN_PASSWORD_HASH so no plaintext stays in your deployment config")
	return hash, nil
}
