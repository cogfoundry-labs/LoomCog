package cmd

import (
	"bytes"
	"crypto/md5"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"hash/crc64"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

type roundTripFunc func(*http.Request) (*http.Response, error)

func (f roundTripFunc) RoundTrip(r *http.Request) (*http.Response, error) {
	return f(r)
}

func startDirectInputAssetTestServer(
	t *testing.T,
	wantPayload []byte,
	wantFilename string,
	wantContentType string,
	assetID string,
) *httptest.Server {
	t.Helper()

	sum := md5.Sum(wantPayload)
	wantMD5Hex := hex.EncodeToString(sum[:])
	wantMD5B64 := base64.StdEncoding.EncodeToString(sum[:])
	crc := crc64.New(crc64.MakeTable(crc64.ECMA))
	_, _ = crc.Write(wantPayload)
	wantCRC := strconv.FormatUint(crc.Sum64(), 10)

	var putCalled, completeCalled atomic.Bool
	const uploadHost = "storage.example.invalid"

	baseTransport := http.DefaultTransport
	http.DefaultTransport = roundTripFunc(func(r *http.Request) (*http.Response, error) {
		if r.URL.Host == uploadHost {
			if r.Method != http.MethodPut || r.URL.Path != "/direct-object" {
				t.Fatalf("unexpected OSS request: %s %s", r.Method, r.URL.Path)
			}
			if r.Header.Get("Authorization") != "" {
				t.Fatal("platform Authorization leaked to OSS PUT")
			}
			if r.Header.Get("Content-MD5") != wantMD5B64 || r.Header.Get("Content-Type") != wantContentType {
				t.Fatalf("unexpected OSS headers: %v", r.Header)
			}
			body, err := io.ReadAll(r.Body)
			_ = r.Body.Close()
			if err != nil {
				t.Fatalf("read OSS PUT body: %v", err)
			}
			if !bytes.Equal(body, wantPayload) {
				t.Fatalf("uploaded bytes mismatch: got %d, want %d", len(body), len(wantPayload))
			}
			putCalled.Store(true)
			header := make(http.Header)
			header.Set("x-oss-hash-crc64ecma", wantCRC)
			return &http.Response{
				StatusCode: http.StatusOK,
				Header:     header,
				Body:       io.NopCloser(strings.NewReader("")),
			}, nil
		}
		return baseTransport.RoundTrip(r)
	})
	t.Cleanup(func() {
		http.DefaultTransport = baseTransport
	})

	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/loom/v1/inputAssets:initDirectUpload":
			var meta struct {
				Filename  string `json:"filename"`
				MimeType  string `json:"mimeType"`
				SizeBytes int64  `json:"sizeBytes"`
				MD5       string `json:"md5"`
				CRC64     string `json:"crc64"`
			}
			if err := json.NewDecoder(r.Body).Decode(&meta); err != nil {
				t.Errorf("decode initDirectUpload: %v", err)
				http.Error(w, "invalid initDirectUpload payload", http.StatusBadRequest)
				return
			}
			if meta.Filename != wantFilename || meta.MimeType != wantContentType || meta.SizeBytes != int64(len(wantPayload)) || meta.MD5 != wantMD5Hex || meta.CRC64 != wantCRC {
				t.Errorf("unexpected init metadata: %+v", meta)
				http.Error(w, "unexpected initDirectUpload metadata", http.StatusBadRequest)
				return
			}
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(map[string]any{
				"ticket":    "ticket-1",
				"uploadUrl": "https://" + uploadHost + "/direct-object?sig=1",
				"headers": map[string]string{
					"Content-MD5":            wantMD5B64,
					"Content-Length":         strconv.Itoa(len(wantPayload)),
					"Content-Type":           wantContentType,
					"x-oss-object-acl":       "private",
					"x-oss-forbid-overwrite": "true",
				},
				"uploadExpiresAt":   time.Now().Add(time.Hour).UTC().Format(time.RFC3339),
				"completeExpiresAt": time.Now().Add(24 * time.Hour).UTC().Format(time.RFC3339),
			})
		case "/loom/v1/inputAssets:completeDirectUpload":
			if !putCalled.Load() {
				t.Error("completeDirectUpload called before OSS PUT")
				http.Error(w, "OSS PUT not completed", http.StatusConflict)
				return
			}
			var body struct {
				Ticket string `json:"ticket"`
			}
			if err := json.NewDecoder(r.Body).Decode(&body); err != nil || body.Ticket != "ticket-1" {
				t.Errorf("unexpected complete body: %+v err=%v", body, err)
				http.Error(w, "invalid completeDirectUpload payload", http.StatusBadRequest)
				return
			}
			completeCalled.Store(true)
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusCreated)
			_ = json.NewEncoder(w).Encode(map[string]any{
				"inputAssetId": assetID,
				"filename":     wantFilename,
				"mimeType":     wantContentType,
				"sizeBytes":    len(wantPayload),
				"uploadedAt":   1700000000,
				"expiresAt":    nil,
			})
		default:
			t.Errorf("unexpected API request: %s %s", r.Method, r.URL.Path)
			http.Error(w, "unexpected API path", http.StatusNotFound)
		}
	}))
	t.Cleanup(func() {
		server.Close()
		if !t.Failed() && (!putCalled.Load() || !completeCalled.Load()) {
			t.Errorf("direct upload incomplete: put=%t complete=%t", putCalled.Load(), completeCalled.Load())
		}
	})
	return server
}

func TestInputAssetUploadUsesDirectUploadFlow(t *testing.T) {
	payload := []byte("\x00\x00\x00\x18ftypmp42\x00\x00\x00\x00mp42isom-sample-video-bytes")

	dir := t.TempDir()
	videoPath := filepath.Join(dir, "产品实拍 01.mp4")
	if err := os.WriteFile(videoPath, payload, 0o600); err != nil {
		t.Fatalf("write temp video: %v", err)
	}

	server := startDirectInputAssetTestServer(t, payload, "产品实拍 01.mp4", "video/mp4", "ia-video-1")

	var stdout bytes.Buffer
	opts := &rootOptions{
		server:  server.URL + "/loom/v1",
		token:   "test-token",
		timeout: time.Second,
		output:  "json",
	}
	cmd := newInputAssetUploadCmd(opts)
	cmd.SetOut(&stdout)
	cmd.SetArgs([]string{videoPath})
	if err := cmd.Execute(); err != nil {
		t.Fatalf("Execute failed: %v", err)
	}

	var resp uploadInputAssetResponse
	if err := json.Unmarshal(stdout.Bytes(), &resp); err != nil {
		t.Fatalf("decode stdout JSON: %v (raw=%q)", err, stdout.String())
	}
	if resp.InputAssetID != "ia-video-1" || resp.MimeType != "video/mp4" || int64(resp.SizeBytes) != int64(len(payload)) {
		t.Fatalf("unexpected response: %+v", resp)
	}
}

func TestInputAssetUploadContentTypeOverrideAndFallback(t *testing.T) {
	dir := t.TempDir()
	unknownPath := filepath.Join(dir, "blob.custombin")
	if err := os.WriteFile(unknownPath, []byte{0x00, 0x01, 0x02, 0x03}, 0o600); err != nil {
		t.Fatalf("write temp file: %v", err)
	}

	got, err := detectInputAssetContentType(unknownPath, "")
	if err != nil {
		t.Fatalf("detectInputAssetContentType failed: %v", err)
	}
	if got != "application/octet-stream" {
		t.Fatalf("fallback Content-Type=%q want application/octet-stream", got)
	}

	gotOverride, err := detectInputAssetContentType(unknownPath, "text/plain; charset=utf-8")
	if err != nil {
		t.Fatalf("detectInputAssetContentType override failed: %v", err)
	}
	if gotOverride != "text/plain" {
		t.Fatalf("override Content-Type=%q want text/plain", gotOverride)
	}
}

func TestResolveInputAssetUploadTimeout(t *testing.T) {
	root := NewRootCmd()
	uploadCmd, _, err := root.Find([]string{"input-asset", "upload"})
	if err != nil {
		t.Fatalf("find input-asset upload: %v", err)
	}

	if got := resolveInputAssetUploadTimeout(uploadCmd, defaultHTTPTimeout); got != defaultInputAssetUploadTimeout {
		t.Fatalf("default timeout=%v want %v", got, defaultInputAssetUploadTimeout)
	}

	if err := root.PersistentFlags().Set("timeout", "30s"); err != nil {
		t.Fatalf("set --timeout flag: %v", err)
	}
	if got := resolveInputAssetUploadTimeout(uploadCmd, defaultHTTPTimeout); got != defaultHTTPTimeout {
		t.Fatalf("explicit --timeout=30s got %v want %v", got, defaultHTTPTimeout)
	}
}

func TestInputAssetUploadTextOutput(t *testing.T) {
	payload := []byte("hello world")
	dir := t.TempDir()
	txtPath := filepath.Join(dir, "brief.txt")
	if err := os.WriteFile(txtPath, payload, 0o600); err != nil {
		t.Fatalf("write temp file: %v", err)
	}

	server := startDirectInputAssetTestServer(t, payload, "brief.txt", "text/plain", "ia-txt-1")

	var stdout bytes.Buffer
	opts := &rootOptions{
		server:  server.URL + "/loom/v1",
		token:   "test-token",
		timeout: time.Second,
		output:  "text",
	}
	cmd := newInputAssetUploadCmd(opts)
	cmd.SetOut(&stdout)
	cmd.SetArgs([]string{txtPath})
	if err := cmd.Execute(); err != nil {
		t.Fatalf("Execute failed: %v", err)
	}

	out := stdout.String()
	for _, want := range []string{"input_asset_id\tia-txt-1", "filename\tbrief.txt", "mime_type\ttext/plain", "size_bytes\t11"} {
		if !strings.Contains(out, want) {
			t.Fatalf("output=%q missing %q", out, want)
		}
	}
}
