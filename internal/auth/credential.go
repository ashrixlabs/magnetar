package auth


import (
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"fmt"
)

const credentialPrefix = "mgt_"

const credentialBytes = 32

type IssuedCredential struct {
	Plaintext string
	Hash  []byte
}

func GenerateCredential() (IssuedCredential, error) {
	var secret [credentialBytes]byte

	if _, err := rand.Read(secret[:]); err != nil {
		return IssuedCredential{}, fmt.Errorf(
			"generate credential: %w",
			err,
		)
	}

	plaintext := credentialPrefix + base64.RawURLEncoding.EncodeToString(secret[:])

	hash := sha256.Sum256([]byte(plaintext))

	return IssuedCredential{
		Plaintext: plaintext,
		Hash:  hash[:],
	}, nil
}

func CredentialHash(plaintext string) ([]byte, error) {
	if len(plaintext) == 0 {
		return nil, ErrInvalidCredential
	}

	if len(plaintext) < len(credentialPrefix) ||
		plaintext[:len(credentialPrefix)] != credentialPrefix {
		return nil, ErrInvalidCredential
	}

	encoded := plaintext[len(credentialPrefix):]

	secret, err := base64.RawURLEncoding.DecodeString(encoded)
	if err != nil {
		return nil, ErrInvalidCredential
	}

	if len(secret) != credentialBytes {
		return nil, ErrInvalidCredential
	}

	hash := sha256.Sum256([]byte(plaintext))

	return hash[:], nil
}
