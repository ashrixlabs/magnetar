package s3

import (
	"encoding/hex"
	"errors"
)

func ObjectKey(sha256 []byte) (string, error) {
	if len(sha256) != 32 {
		return "", errors.New("SHA-256 digest must be exactly 32 bytes")
	}

	digest := hex.EncodeToString(sha256)

	return "objects/sha256/" + digest[:2] + "/" + digest[2:4] + "/" + digest, nil
}

func ObjectKeyFromValidatedHex(digest string) string {
	return "objects/sha256/" + digest[:2] + "/" + digest[2:4] + "/" + digest
}
