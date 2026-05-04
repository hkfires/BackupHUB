package slaver

import (
	"crypto/sha256"
	"encoding/hex"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"testing"

	"backuphub/internal/config"
	"backuphub/internal/metrics"
	"backuphub/internal/payload"
)

func TestBackupEndpointStreamsDeterministicPayload(t *testing.T) {
	cfg := config.SlaverConfig{
		NodeID:        "node-a",
		BearerToken:   "secret",
		MaxBackupSize: config.Size{Bytes: 1024 * 1024},
	}
	handler := NewHandler(cfg, slog.Default(), metrics.NewRegistry("slaver"))
	server := httptest.NewServer(handler)
	defer server.Close()

	req, err := http.NewRequest(http.MethodGet, server.URL+"/v1/backup?job_id=j1&backup_type=full&dataset_id=d1&size=4096&seed=123", nil)
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("Authorization", "Bearer secret")

	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		t.Fatalf("unexpected status %d", resp.StatusCode)
	}
	hash := sha256.New()
	n, err := io.Copy(hash, resp.Body)
	if err != nil {
		t.Fatal(err)
	}
	if n != 4096 {
		t.Fatalf("bytes=%d want 4096", n)
	}
	want, err := payload.HashHex(123, 4096)
	if err != nil {
		t.Fatal(err)
	}
	got := hex.EncodeToString(hash.Sum(nil))
	if got != want {
		t.Fatalf("sha256=%s want %s", got, want)
	}
}

func TestBackupEndpointRejectsUnauthorized(t *testing.T) {
	cfg := config.SlaverConfig{
		NodeID:        "node-a",
		BearerToken:   "secret",
		MaxBackupSize: config.Size{Bytes: 1024 * 1024},
	}
	handler := NewHandler(cfg, slog.Default(), metrics.NewRegistry("slaver"))
	server := httptest.NewServer(handler)
	defer server.Close()

	resp, err := http.Get(server.URL + "/v1/backup?job_id=j1&backup_type=full&dataset_id=d1&size=1&seed=1")
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusUnauthorized {
		t.Fatalf("status=%d want %d", resp.StatusCode, http.StatusUnauthorized)
	}
}
