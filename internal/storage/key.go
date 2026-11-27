package storage

import (
	"encoding/hex"
	"errors"
	"strings"
)

func ObjectKey(sha256 []byte) (string, error) {
	if len(sha256) != 32 {
		return "", errors.New("SHA-256 digest must be exactly 32 bytes")
	}

	digest := hex.EncodeToString(sha256)

	return "objects/sha256/" + digest[:2] + "/" + digest[2:4] + "/" + digest, nil
}

func ObjectKeyFromHex(digest string) (string, error) {
	if len(digest) != 64 {
		return "", errors.New("SHA-256 hex digest must contain 64 characters")
	}

	if _, err := hex.DecodeString(digest); err != nil {
		return "", errors.New("invalid SHA-256 hexadecimal digest")
	}

	return ObjectKeyFromValidatedHex(strings.ToLower(digest)), nil
}

func ObjectKeyFromValidatedHex(digest string) string {
	return "objects/sha256/" + digest[:2] + "/" + digest[2:4] + "/" + digest
}
