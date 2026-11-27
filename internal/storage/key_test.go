package storage


import (
	"encoding/hex"
	"strings"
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

func TestObjectKeyFromHex(t *testing.T) {
	digest := strings.Repeat("AB", 32)

	key, err := ObjectKeyFromHex(digest)
	if err != nil {
		t.Fatal(err)
	}

	if strings.Contains(key, "AB") {
		t.Fatalf("expected normalized lowercase key, got %s", key)
	}
}

func TestObjectKeyFromHexRejectsInvalidInput(t *testing.T) {
	tests := []string{
		"",
		"abc",
		strings.Repeat("z", 64),
		strings.Repeat("a", 63),
	}

	for _, digest := range tests {
		if _, err := ObjectKeyFromHex(digest); err == nil {
			t.Fatalf("expected error for digest %q", digest)
		}
	}
}