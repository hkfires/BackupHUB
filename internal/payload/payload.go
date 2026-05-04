package payload

import (
	"crypto/sha256"
	"encoding/hex"
	"io"
)

type Reader struct {
	state     uint64
	remaining int64
}

func NewReader(seed int64, size int64) *Reader {
	state := uint64(seed)
	if state == 0 {
		state = 0x9e3779b97f4a7c15
	}
	return &Reader{state: state, remaining: size}
}

func (r *Reader) Read(p []byte) (int, error) {
	if r.remaining <= 0 {
		return 0, io.EOF
	}
	if int64(len(p)) > r.remaining {
		p = p[:r.remaining]
	}
	for i := range p {
		r.state = r.state*6364136223846793005 + 1442695040888963407
		p[i] = byte(r.state >> 56)
	}
	r.remaining -= int64(len(p))
	return len(p), nil
}

func HashHex(seed int64, size int64) (string, error) {
	hash := sha256.New()
	if _, err := io.Copy(hash, NewReader(seed, size)); err != nil {
		return "", err
	}
	return hex.EncodeToString(hash.Sum(nil)), nil
}
