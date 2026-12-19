package repository

import (
	"encoding/base64"
	"errors"
	"fmt"
	"strings"
	"time"
)

const (
	DefaultListLimit = 50
	MaxListLimit     = 200
)

var ErrInvalidCursor = errors.New("invalid pagination cursor")

// ClampLimit bounds a requested page size to [1, MaxListLimit], defaulting to DefaultListLimit.
func ClampLimit(limit int) int {
	if limit <= 0 {
		return DefaultListLimit
	}
	if limit > MaxListLimit {
		return MaxListLimit
	}
	return limit
}

// EncodeTimeIDCursor encodes a (timestamp, id) pair into an opaque base64url cursor.
func EncodeTimeIDCursor(t time.Time, id string) string {
	payload := fmt.Sprintf("%s|%s", t.UTC().Format(time.RFC3339Nano), id)
	return base64.RawURLEncoding.EncodeToString([]byte(payload))
}

// DecodeTimeIDCursor decodes an opaque base64url cursor into a (timestamp, id) pair.
func DecodeTimeIDCursor(cursor string) (time.Time, string, error) {
	if cursor == "" {
		return time.Time{}, "", ErrInvalidCursor
	}
	raw, err := base64.RawURLEncoding.DecodeString(cursor)
	if err != nil {
		return time.Time{}, "", ErrInvalidCursor
	}
	parts := strings.SplitN(string(raw), "|", 2)
	if len(parts) != 2 || parts[1] == "" {
		return time.Time{}, "", ErrInvalidCursor
	}
	t, err := time.Parse(time.RFC3339Nano, parts[0])
	if err != nil {
		return time.Time{}, "", ErrInvalidCursor
	}
	return t.UTC(), parts[1], nil
}
