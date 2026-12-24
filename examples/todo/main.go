// Command todo is a replicated to-do list service for Kubernetes: a JSON
// REST API backed by msql, deployed as a StatefulSet with kmsql. The
// manifests are in the k8s directory next to this file.
//
// Configuration comes from the environment:
//
//	DATA_DIR     data directory, a persistent volume (default: /data)
//	HTTP_ADDR    address of the REST API and probes (default: :8080)
//	MSQL_SECRET  secret shared by all pods
//
// Everything else (node identity, addresses, peers, when to create the
// cluster, whether to leave it on shutdown) is worked out by kmsql from the
// pod it runs in.
package main

import (
	"context"
	"errors"
	"log"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/tpyle/msql"

	"github.com/tpyle/kmsql"
)

// shutdownTimeout must stay below the pod's terminationGracePeriodSeconds
// so the node finishes leaving or closing before Kubernetes kills it.
const shutdownTimeout = 20 * time.Second

func env(key, fallback string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return fallback
}

func main() {
	node, err := kmsql.Open(context.Background(),
		kmsql.WithDataDir(env("DATA_DIR", "/data")),
		kmsql.WithMsqlOptions(
			msql.WithSharedSecret(os.Getenv("MSQL_SECRET")),
			msql.WithMigrations(schema...),
		),
	)
	if err != nil {
		log.Fatal(err)
	}

	api := &API{DB: node.DB(), Node: node, Now: time.Now}
	mux := http.NewServeMux()
	mux.Handle("/", api.Handler())
	mux.Handle("GET /readyz", node.ReadyHandler())
	mux.Handle("GET /livez", node.LiveHandler())
	srv := &http.Server{Addr: env("HTTP_ADDR", ":8080"), Handler: mux, ReadHeaderTimeout: 5 * time.Second}
	go func() {
		if err := srv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			log.Fatal(err)
		}
	}()
	log.Printf("pod %s: REST API on %s, cluster traffic on %s", node.ID(), srv.Addr, node.Addr())

	sig := make(chan os.Signal, 1)
	signal.Notify(sig, os.Interrupt, syscall.SIGTERM)
	<-sig

	ctx, cancel := context.WithTimeout(context.Background(), shutdownTimeout)
	defer cancel()
	_ = srv.Shutdown(ctx)
	// Leaves the cluster if this pod is being scaled away, otherwise just
	// stops and keeps the membership for the restart.
	if err := node.Shutdown(ctx); err != nil {
		log.Fatal(err)
	}
}
