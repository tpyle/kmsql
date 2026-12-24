package kube

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"os"
	"strings"
	"time"
)

// Default locations of the credentials Kubernetes mounts into every pod.
const (
	DefaultTokenFile     = "/var/run/secrets/kubernetes.io/serviceaccount/token"
	DefaultCAFile        = "/var/run/secrets/kubernetes.io/serviceaccount/ca.crt"
	DefaultNamespaceFile = "/var/run/secrets/kubernetes.io/serviceaccount/namespace"
)

// ErrNotInCluster is returned by InCluster when the process does not appear
// to run inside a Kubernetes pod.
var ErrNotInCluster = errors.New("kube: not running in a Kubernetes pod (KUBERNETES_SERVICE_HOST is not set)")

// StatusError is returned when the API server answers with an unexpected
// HTTP status.
type StatusError struct {
	// Code is the HTTP status code.
	Code int
	// Message is the message from the API server, when it sent one.
	Message string
}

// Error implements the error interface.
func (e *StatusError) Error() string {
	if e.Message == "" {
		return fmt.Sprintf("kube: API server returned status %d", e.Code)
	}
	return fmt.Sprintf("kube: API server returned status %d: %s", e.Code, e.Message)
}

// Config configures an API client.
type Config struct {
	// BaseURL is the address of the API server, such as
	// https://10.96.0.1:443.
	BaseURL string
	// TokenFile holds the bearer token. It is read again for every request
	// because Kubernetes rotates service account tokens.
	TokenFile string
	// CAFile holds the PEM encoded certificate authority of the API
	// server. It is ignored when HTTPClient is set.
	CAFile string
	// HTTPClient, when set, is used instead of a client built from CAFile.
	HTTPClient *http.Client
	// ReadFile reads the token and CA files. Nil means os.ReadFile.
	ReadFile func(name string) ([]byte, error)
}

// apiClient implements Client with plain HTTP requests.
type apiClient struct {
	base      string
	tokenFile string
	http      *http.Client
	readFile  func(string) ([]byte, error)
}

// InCluster returns a Client for the API server of the cluster the process
// runs in, authenticated as the pod's service account.
func InCluster() (Client, error) {
	host, port := os.Getenv("KUBERNETES_SERVICE_HOST"), os.Getenv("KUBERNETES_SERVICE_PORT")
	if host == "" {
		return nil, ErrNotInCluster
	}
	if port == "" {
		port = "443"
	}
	return New(Config{
		BaseURL:   "https://" + net.JoinHostPort(host, port),
		TokenFile: DefaultTokenFile,
		CAFile:    DefaultCAFile,
	})
}

// New returns a Client for the API server described by cfg.
func New(cfg Config) (Client, error) {
	if cfg.BaseURL == "" {
		return nil, errors.New("kube: an API server URL is required")
	}
	if cfg.ReadFile == nil {
		cfg.ReadFile = os.ReadFile
	}
	c := &apiClient{
		base:      strings.TrimRight(cfg.BaseURL, "/"),
		tokenFile: cfg.TokenFile,
		http:      cfg.HTTPClient,
		readFile:  cfg.ReadFile,
	}
	if c.http == nil {
		tlsCfg := &tls.Config{MinVersion: tls.VersionTLS12}
		if cfg.CAFile != "" {
			pem, err := cfg.ReadFile(cfg.CAFile)
			if err != nil {
				return nil, fmt.Errorf("kube: read CA certificate: %w", err)
			}
			pool := x509.NewCertPool()
			if !pool.AppendCertsFromPEM(pem) {
				return nil, fmt.Errorf("kube: no certificates found in %s", cfg.CAFile)
			}
			tlsCfg.RootCAs = pool
		}
		c.http = &http.Client{
			Timeout:   15 * time.Second,
			Transport: &http.Transport{TLSClientConfig: tlsCfg, IdleConnTimeout: 90 * time.Second},
		}
	}
	return c, nil
}

// get performs a GET request and decodes a successful JSON response into
// out. found is false, without an error, when the object does not exist.
func (c *apiClient) get(ctx context.Context, path string, out any) (found bool, err error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, c.base+path, nil)
	if err != nil {
		return false, err
	}
	req.Header.Set("Accept", "application/json")
	if c.tokenFile != "" {
		token, err := c.readFile(c.tokenFile)
		if err != nil {
			return false, fmt.Errorf("kube: read service account token: %w", err)
		}
		req.Header.Set("Authorization", "Bearer "+strings.TrimSpace(string(token)))
	}
	resp, err := c.http.Do(req)
	if err != nil {
		return false, fmt.Errorf("kube: %w", err)
	}
	defer func() { _ = resp.Body.Close() }()
	body, err := io.ReadAll(io.LimitReader(resp.Body, 4<<20))
	if err != nil {
		return false, fmt.Errorf("kube: read response: %w", err)
	}
	switch {
	case resp.StatusCode == http.StatusNotFound:
		return false, nil
	case resp.StatusCode != http.StatusOK:
		var status struct {
			Message string `json:"message"`
		}
		_ = json.Unmarshal(body, &status)
		return false, &StatusError{Code: resp.StatusCode, Message: status.Message}
	}
	if err := json.Unmarshal(body, out); err != nil {
		return false, fmt.Errorf("kube: decode response: %w", err)
	}
	return true, nil
}

// StatefulSet implements Client.
func (c *apiClient) StatefulSet(ctx context.Context, namespace, name string) (StatefulSet, error) {
	var obj struct {
		Spec struct {
			Replicas    *int   `json:"replicas"`
			ServiceName string `json:"serviceName"`
		} `json:"spec"`
	}
	path := "/apis/apps/v1/namespaces/" + url.PathEscape(namespace) + "/statefulsets/" + url.PathEscape(name)
	found, err := c.get(ctx, path, &obj)
	if err != nil {
		return StatefulSet{}, err
	}
	if !found {
		return StatefulSet{}, &StatusError{Code: http.StatusNotFound, Message: fmt.Sprintf("statefulset %s/%s not found", namespace, name)}
	}
	// The API server defaults an omitted replica count to one.
	replicas := 1
	if obj.Spec.Replicas != nil {
		replicas = *obj.Spec.Replicas
	}
	return StatefulSet{Replicas: replicas, ServiceName: obj.Spec.ServiceName}, nil
}

// Pod implements Client.
func (c *apiClient) Pod(ctx context.Context, namespace, name string) (Pod, error) {
	var obj struct {
		Status struct {
			Conditions []struct {
				Type   string `json:"type"`
				Status string `json:"status"`
			} `json:"conditions"`
		} `json:"status"`
	}
	path := "/api/v1/namespaces/" + url.PathEscape(namespace) + "/pods/" + url.PathEscape(name)
	found, err := c.get(ctx, path, &obj)
	if err != nil || !found {
		return Pod{}, err
	}
	pod := Pod{Exists: true}
	for _, cond := range obj.Status.Conditions {
		if cond.Type == "Ready" && cond.Status == "True" {
			pod.Ready = true
		}
	}
	return pod, nil
}
