package payload

import (
	"bytes"
	"io"
	"testing"
)

func TestReaderIsDeterministic(t *testing.T) {
	first, err := io.ReadAll(NewReader(42, 1024))
	if err != nil {
		t.Fatal(err)
	}
	second, err := io.ReadAll(NewReader(42, 1024))
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(first, second) {
		t.Fatal("same seed and size produced different data")
	}
	third, err := io.ReadAll(NewReader(43, 1024))
	if err != nil {
		t.Fatal(err)
	}
	if bytes.Equal(first, third) {
		t.Fatal("different seeds produced the same data")
	}
}

func TestHashHex(t *testing.T) {
	a, err := HashHex(99, 4096)
	if err != nil {
		t.Fatal(err)
	}
	b, err := HashHex(99, 4096)
	if err != nil {
		t.Fatal(err)
	}
	if a != b {
		t.Fatalf("hash mismatch: %s != %s", a, b)
	}
}
