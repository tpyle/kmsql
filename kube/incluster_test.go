package kube

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"errors"
	"math/big"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// fakeAPI is a minimal Kubernetes API server.
type fakeAPI struct {
	mu       sync.Mutex
	token    string
	replies  map[string]reply
	requests []string
}

type reply struct {
	status int
	body   string
}

func (f *fakeAPI) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.requests = append(f.requests, r.URL.Path)
	if r.Header.Get("Authorization") != "Bearer "+f.token {
		w.WriteHeader(http.StatusUnauthorized)
		_, _ = w.Write([]byte(`{"message": "Unauthorized"}`))
		return
	}
	rep, ok := f.replies[r.URL.Path]
	if !ok {
		w.WriteHeader(http.StatusNotFound)
		_, _ = w.Write([]byte(`{"message": "not found"}`))
		return
	}
	w.WriteHeader(rep.status)
	_, _ = w.Write([]byte(rep.body))
}

// setup starts a TLS API server and writes its CA and a token to disk the
// way Kubernetes mounts them into a pod.
func setup(t *testing.T) (*fakeAPI, Config) {
	t.Helper()
	api := &fakeAPI{token: "tok-1", replies: map[string]reply{}}
	srv := httptest.NewTLSServer(api)
	t.Cleanup(srv.Close)
	dir := t.TempDir()
	caFile, tokenFile := filepath.Join(dir, "ca.crt"), filepath.Join(dir, "token")
	ca := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: srv.Certificate().Raw})
	if err := os.WriteFile(caFile, ca, 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(tokenFile, []byte("tok-1\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	return api, Config{BaseURL: srv.URL + "/", TokenFile: tokenFile, CAFile: caFile}
}

const stsPath = "/apis/apps/v1/namespaces/prod/statefulsets/app"

func TestStatefulSet(t *testing.T) {
	api, cfg := setup(t)
	c, err := New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()

	api.replies[stsPath] = reply{200, `{"spec": {"replicas": 5, "serviceName": "app-headless", "other": true}}`}
	got, err := c.StatefulSet(ctx, "prod", "app")
	if err != nil || got != (StatefulSet{Replicas: 5, ServiceName: "app-headless"}) {
		t.Fatalf("got %+v, %v", got, err)
	}

	api.replies[stsPath] = reply{200, `{"spec": {"replicas": 0, "serviceName": "s"}}`}
	if got, err := c.StatefulSet(ctx, "prod", "app"); err != nil || got.Replicas != 0 {
		t.Fatalf("explicit zero replicas: %+v, %v", got, err)
	}

	api.replies[stsPath] = reply{200, `{"spec": {"serviceName": "s"}}`}
	if got, err := c.StatefulSet(ctx, "prod", "app"); err != nil || got.Replicas != 1 {
		t.Fatalf("omitted replicas must default to one: %+v, %v", got, err)
	}

	var se *StatusError
	if _, err := c.StatefulSet(ctx, "prod", "missing"); !errors.As(err, &se) || se.Code != 404 {
		t.Fatalf("missing statefulset: %v", err)
	}

	api.replies[stsPath] = reply{403, `{"message": "forbidden: cannot get statefulsets"}`}
	if _, err := c.StatefulSet(ctx, "prod", "app"); !errors.As(err, &se) || se.Code != 403 || se.Message == "" || se.Error() == "" {
		t.Fatalf("forbidden: %v", err)
	}

	api.replies[stsPath] = reply{500, `not json`}
	if _, err := c.StatefulSet(ctx, "prod", "app"); !errors.As(err, &se) || se.Code != 500 || se.Message != "" || se.Error() == "" {
		t.Fatalf("server error: %v", err)
	}

	api.replies[stsPath] = reply{200, `{"spec": `}
	if _, err := c.StatefulSet(ctx, "prod", "app"); err == nil || errors.As(err, &se) {
		t.Fatalf("malformed body: %v", err)
	}
}

func TestPod(t *testing.T) {
	api, cfg := setup(t)
	c, err := New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	const pods = "/api/v1/namespaces/prod/pods/"
	api.replies[pods+"app-0"] = reply{200, `{"metadata": {"name": "app-0", "deletionTimestamp": "2026-01-01T00:00:00Z"},
		"status": {"conditions": [{"type": "Initialized", "status": "True"}, {"type": "Ready", "status": "True"}]}}`}
	if got, err := c.Pod(ctx, "prod", "app-0"); err != nil || got != (Pod{Exists: true, Ready: true}) {
		t.Fatalf("ready (terminating) pod: %+v %v", got, err)
	}
	api.replies[pods+"app-1"] = reply{200, `{"status": {"conditions": [{"type": "Ready", "status": "False"}, {"type": "ContainersReady", "status": "True"}]}}`}
	if got, err := c.Pod(ctx, "prod", "app-1"); err != nil || got != (Pod{Exists: true}) {
		t.Fatalf("unready pod: %+v %v", got, err)
	}
	api.replies[pods+"app-2"] = reply{200, `{}`}
	if got, err := c.Pod(ctx, "prod", "app-2"); err != nil || got != (Pod{Exists: true}) {
		t.Fatalf("pod without status: %+v %v", got, err)
	}
	if got, err := c.Pod(ctx, "prod", "app-9"); err != nil || got != (Pod{}) {
		t.Fatalf("missing pod: %+v %v", got, err)
	}
	api.replies[pods+"app-3"] = reply{503, ``}
	if _, err := c.Pod(ctx, "prod", "app-3"); err == nil {
		t.Fatal("expected an error")
	}
	// Names are escaped rather than interpreted as path segments.
	if got, err := c.Pod(ctx, "prod", "../../secrets"); err != nil || got.Exists {
		t.Fatalf("got %+v %v", got, err)
	}
	api.mu.Lock()
	last := api.requests[len(api.requests)-1]
	api.mu.Unlock()
	if want, _ := url.PathUnescape(pods + "..%2F..%2Fsecrets"); last != want {
		t.Fatalf("request path: %q", last)
	}
}

func TestTokenIsReadForEveryRequest(t *testing.T) {
	api, cfg := setup(t)
	c, err := New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	api.replies[stsPath] = reply{200, `{"spec": {"replicas": 1}}`}
	if _, err := c.StatefulSet(context.Background(), "prod", "app"); err != nil {
		t.Fatal(err)
	}
	// Kubernetes rotates the token: the server now expects a new one.
	api.mu.Lock()
	api.token = "tok-2"
	api.mu.Unlock()
	var se *StatusError
	if _, err := c.StatefulSet(context.Background(), "prod", "app"); !errors.As(err, &se) || se.Code != 401 {
		t.Fatalf("stale token: %v", err)
	}
	if err := os.WriteFile(cfg.TokenFile, []byte("tok-2"), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := c.StatefulSet(context.Background(), "prod", "app"); err != nil {
		t.Fatalf("rotated token: %v", err)
	}
	if err := os.Remove(cfg.TokenFile); err != nil {
		t.Fatal(err)
	}
	if _, err := c.StatefulSet(context.Background(), "prod", "app"); err == nil {
		t.Fatal("expected an error when the token is unreadable")
	}
}

func TestNewErrors(t *testing.T) {
	if _, err := New(Config{}); err == nil {
		t.Fatal("expected an error without a URL")
	}
	if _, err := New(Config{BaseURL: "https://x", CAFile: "/does/not/exist"}); err == nil {
		t.Fatal("expected an error for a missing CA file")
	}
	bad := filepath.Join(t.TempDir(), "ca.crt")
	_ = os.WriteFile(bad, []byte("not pem"), 0o600)
	if _, err := New(Config{BaseURL: "https://x", CAFile: bad}); err == nil {
		t.Fatal("expected an error for an invalid CA file")
	}
	// Without a CA file the system roots are used.
	if _, err := New(Config{BaseURL: "https://x"}); err != nil {
		t.Fatal(err)
	}
}

func TestUntrustedServerIsRejected(t *testing.T) {
	_, cfg := setup(t)
	// Replace the CA with an unrelated one: the server is no longer trusted.
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	tmpl := &x509.Certificate{
		SerialNumber: big.NewInt(1), Subject: pkix.Name{CommonName: "other-ca"},
		NotBefore: time.Now().Add(-time.Hour), NotAfter: time.Now().Add(time.Hour),
		IsCA: true, BasicConstraintsValid: true, KeyUsage: x509.KeyUsageCertSign,
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, &key.PublicKey, key)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(cfg.CAFile, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der}), 0o600); err != nil {
		t.Fatal(err)
	}
	c, err := New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := c.Pod(context.Background(), "ns", "pod"); err == nil {
		t.Fatal("expected a certificate error")
	}
}

func TestContextCancellation(t *testing.T) {
	_, cfg := setup(t)
	c, _ := New(cfg)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := c.Pod(ctx, "ns", "pod"); !errors.Is(err, context.Canceled) {
		t.Fatalf("got %v", err)
	}
}

func TestInCluster(t *testing.T) {
	t.Setenv("KUBERNETES_SERVICE_HOST", "")
	if _, err := InCluster(); !errors.Is(err, ErrNotInCluster) {
		t.Fatalf("got %v", err)
	}
	// Inside a pod the mounted CA must be readable; here it is not.
	t.Setenv("KUBERNETES_SERVICE_HOST", "fd00::1")
	t.Setenv("KUBERNETES_SERVICE_PORT", "")
	if _, err := os.Stat(DefaultCAFile); err == nil {
		t.Skip("running inside a pod")
	}
	if _, err := InCluster(); err == nil || errors.Is(err, ErrNotInCluster) {
		t.Fatalf("got %v", err)
	}
}

func TestCustomHTTPClientAndConcurrency(t *testing.T) {
	var calls atomic.Int64
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		if r.Header.Get("Authorization") != "" {
			t.Error("no token file was configured, so no token must be sent")
		}
		_, _ = w.Write([]byte(`{"spec": {"replicas": 2, "serviceName": "s"}}`))
	}))
	defer srv.Close()
	c, err := New(Config{BaseURL: srv.URL, HTTPClient: srv.Client()})
	if err != nil {
		t.Fatal(err)
	}
	var wg sync.WaitGroup
	for i := 0; i < 20; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if got, err := c.StatefulSet(context.Background(), "ns", "app"); err != nil || got.Replicas != 2 {
				t.Errorf("got %+v, %v", got, err)
			}
		}()
	}
	wg.Wait()
	if calls.Load() != 20 {
		t.Fatalf("calls: %d", calls.Load())
	}
}

func BenchmarkStatefulSet(b *testing.B) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		_, _ = w.Write([]byte(`{"spec": {"replicas": 3, "serviceName": "s"}}`))
	}))
	defer srv.Close()
	c, _ := New(Config{BaseURL: srv.URL, HTTPClient: srv.Client()})
	for b.Loop() {
		if _, err := c.StatefulSet(context.Background(), "ns", "app"); err != nil {
			b.Fatal(err)
		}
	}
}
