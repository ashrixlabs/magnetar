package s3

import (
	"encoding/hex"
	"testing"
)

func TestObjectKey(t *testing.T) {
	digest := make([]byte, 32)
	for i := range digest {
		digest[i] = byte(i)
	}

	key, err := ObjectKey(digest)
	if err != nil {
		t.Fatal(err)
	}

	encoded := hex.EncodeToString(digest)
	expected := "objects/sha256/" +
		encoded[:2] + "/" +
		encoded[2:4] + "/" +
		encoded

	if key != expected {
		t.Fatalf("expected %q, got %q", expected, key)
	}
}

func TestObjectKeyRejectsInvalidDigest(t *testing.T) {
	tests := [][]byte{
		nil,
		{},
		make([]byte, 31),
		make([]byte, 33),
	}

	for _, digest := range tests {
		if _, err := ObjectKey(digest); err == nil {
			t.Fatalf("expected invalid digest error for length %d", len(digest))
		}
	}
}


