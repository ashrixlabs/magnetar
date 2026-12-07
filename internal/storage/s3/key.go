package s3

import (
	"encoding/hex"
	"errors"
	"fmt"
	"strings"
)

func ObjectKey(sha256 []byte) (string, error) {
	if len(sha256) != 32 {
		return "", errors.New("SHA-256 digest must be exactly 32 bytes")
	}

	digest := hex.EncodeToString(sha256)

	return "objects/sha256/" + digest[:2] + "/" + digest[2:4] + "/" + digest, nil
}

func ParseObjectKey(key string) ([]byte, error) {
	const prefix = "objects/sha256/"

	if !strings.HasPrefix(key, prefix) {
		return nil, errors.New("invalid content object key prefix")
	}

	remainder := strings.TrimPrefix(key, prefix)
	parts := strings.Split(remainder, "/")

	if len(parts) != 3 {
		return nil, errors.New("invalid content object key structure")
	}

	if len(parts[0]) != 2 || len(parts[1]) != 2 || len(parts[2]) != 64 {
		return nil, errors.New("invalid content object key components")
	}

	digest, err := hex.DecodeString(parts[2])
	if err != nil {
		return nil, fmt.Errorf("decode content object digest: %w", err)
	}

	if hex.EncodeToString(digest) != parts[2] {
		return nil, errors.New("content object digest is not canonical lowercase hex")
	}

	if parts[0] != parts[2][:2] || parts[1] != parts[2][2:4] {
		return nil, errors.New("content object key does not match its digest")
	}

	return digest, nil
}

func ObjectKeyFromValidatedHex(digest string) string {
	return "objects/sha256/" + digest[:2] + "/" + digest[2:4] + "/" + digest
}
