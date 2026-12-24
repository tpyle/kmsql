// Package kmsql runs an msql node inside a Kubernetes StatefulSet.
//
// msql replicates a SQL database between the instances of a program but
// knows nothing about Kubernetes. kmsql supplies what a StatefulSet
// deployment needs:
//
//   - the node's identity and stable network address are derived from the
//     pod;
//   - pods find each other through the StatefulSet's headless service;
//   - the first pod creates the cluster, guarded against creating a second
//     one by mistake;
//   - on shutdown the node leaves the cluster if the pod is being scaled
//     away and merely stops if it will be restarted;
//   - members whose pods disappeared without leaving are removed.
//
// A program calls Open instead of msql.Open and Shutdown instead of Close:
//
//	node, err := kmsql.Open(ctx,
//		kmsql.WithDataDir("/data"),
//		kmsql.WithMsqlOptions(msql.WithSharedSecret(secret)),
//	)
//	if err != nil { ... }
//	db := node.DB()
//	...
//	// on SIGTERM
//	err = node.Shutdown(ctx)
//
// The pod's service account needs permission to get StatefulSets and pods
// in its namespace.
package kmsql

import (
	"context"
	"fmt"
	"log/slog"
	"sync"
	"sync/atomic"
	"time"

	"github.com/tpyle/msql"
	"github.com/tpyle/msql/discovery"

	"github.com/tpyle/kmsql/kube"
)

// member is the part of an msql node that kmsql drives. *msql.Node
// implements it.
type member interface {
	IsLeader() bool
	Leader() (id, addr string)
	Members() ([]msql.Member, error)
	Remove(ctx context.Context, id string) error
	Leave(ctx context.Context) error
	Close() error
}

// Node is an msql node running in a StatefulSet pod. It embeds the
// *msql.Node, so the database handle and all cluster information are
// available directly, for example node.DB().
type Node struct {
	*msql.Node

	m           member
	id          identity
	client      kube.Client
	log         *slog.Logger
	leaveOnZero bool

	cancelReconcile context.CancelFunc
	reconcileDone   chan struct{}
	stopOnce        sync.Once
	stopped         atomic.Bool
}

// lookupTimeout bounds the StatefulSet lookup made during shutdown.
const lookupTimeout = 5 * time.Second

// Open starts an msql node configured for the StatefulSet pod the process
// runs in and returns once the node is part of the cluster.
//
// The node ID is the pod name, the node advertises the pod's stable DNS
// name, and peers are discovered through the headless service. The pod with
// ordinal 0 creates the cluster if it cannot join one within the bootstrap
// grace period and no other pod of the StatefulSet is ready; all other pods
// only ever join.
//
// ctx bounds reading the StatefulSet at startup and, on ordinal 0, the
// attempts to join a cluster that is known to exist. Joining is otherwise
// bounded by msql's join timeout.
func Open(ctx context.Context, opts ...Option) (*Node, error) {
	cfg := config{
		port:              DefaultPort,
		bootstrapGrace:    DefaultBootstrapGrace,
		reconcileInterval: DefaultReconcileInterval,
		reconcile:         true,
		sys:               realSystem(),
		open:              func(_ bool, opts ...msql.Option) (*msql.Node, error) { return msql.Open(opts...) },
	}
	for _, opt := range opts {
		if opt != nil {
			opt(&cfg)
		}
	}
	if cfg.logger == nil {
		cfg.logger = slog.Default()
	}
	if cfg.port <= 0 || cfg.port > 65535 {
		return nil, fmt.Errorf("kmsql: invalid port %d", cfg.port)
	}
	id, err := resolveIdentity(&cfg)
	if err != nil {
		return nil, err
	}
	if cfg.client == nil {
		if cfg.client, err = kube.InCluster(); err != nil {
			return nil, fmt.Errorf("kmsql: %w", err)
		}
	}
	log := cfg.logger.With("pod", id.pod)

	sts, known, err := lookupStatefulSet(ctx, &cfg, id, log)
	if err != nil {
		return nil, err
	}
	service := cfg.service
	if service == "" {
		service = sts.ServiceName
	}
	if service == "" {
		return nil, fmt.Errorf("kmsql: StatefulSet %s/%s has no serviceName; a headless service is required", id.namespace, id.statefulSet)
	}

	inner, err := openNode(ctx, &cfg, id, service, sts.Replicas, known, log)
	if err != nil {
		return nil, err
	}
	n := &Node{
		Node:        inner,
		m:           inner,
		id:          id,
		client:      cfg.client,
		log:         log,
		leaveOnZero: cfg.leaveOnZero,
	}
	n.startReconciler(cfg.reconcile, cfg.reconcileInterval)
	return n, nil
}

// lookupStatefulSet reads the StatefulSet. When the headless service is
// configured the lookup is optional and tried once; otherwise it is needed
// to learn the service name and retried until ctx is done.
func lookupStatefulSet(ctx context.Context, cfg *config, id identity, log *slog.Logger) (sts kube.StatefulSet, known bool, err error) {
	backoff := 500 * time.Millisecond
	for {
		sts, err = cfg.client.StatefulSet(ctx, id.namespace, id.statefulSet)
		if err == nil {
			return sts, true, nil
		}
		if cfg.service != "" {
			log.Warn("could not read the StatefulSet; continuing with the configured headless service", "error", err)
			return kube.StatefulSet{}, false, nil
		}
		log.Warn("could not read the StatefulSet; retrying", "error", err)
		select {
		case <-ctx.Done():
			return kube.StatefulSet{}, false, fmt.Errorf("kmsql: read StatefulSet %s/%s: %w", id.namespace, id.statefulSet, err)
		case <-time.After(backoff):
		}
		if backoff < 5*time.Second {
			backoff *= 2
		}
	}
}

// baseOptions returns the msql options derived from the pod.
func baseOptions(cfg *config, id identity, service string) []msql.Option {
	opts := []msql.Option{
		msql.WithNodeID(id.pod),
		msql.WithBindAddr(fmt.Sprintf(":%d", cfg.port)),
		msql.WithAdvertiseAddr(id.advertiseAddr(service, cfg.port)),
		msql.WithDiscovery(discovery.DNS(id.serviceHost(service), cfg.port)),
		msql.WithLogger(cfg.logger),
	}
	if cfg.dataDir != "" {
		opts = append(opts, msql.WithDataDir(cfg.dataDir))
	}
	return opts
}

// openNode opens the msql node.
//
// Pods other than ordinal 0 join the cluster. Ordinal 0 is the one that
// creates it, but must not do so when a cluster already exists: that would
// happen if pod 0 lost its volume while the other pods kept running, and
// would split the data in two. So ordinal 0 first tries to join for the
// bootstrap grace period, and creates a cluster only if that fails and no
// other pod of the StatefulSet is ready. A ready pod sees a leader, which
// proves that a cluster exists; pod 0 then keeps trying to join until ctx
// is done. A pod that still has its state returns from the first attempt
// right away, and a StatefulSet with a single replica has no peers to look
// for.
func openNode(ctx context.Context, cfg *config, id identity, service string, replicas int, known bool, log *slog.Logger) (*msql.Node, error) {
	base := baseOptions(cfg, id, service)
	join := func(extra ...msql.Option) (*msql.Node, error) {
		out := append([]msql.Option{}, base...)
		out = append(out, cfg.msqlOptions...)
		return cfg.open(false, append(out, extra...)...)
	}
	bootstrap := func() (*msql.Node, error) {
		out := append([]msql.Option{}, base...)
		out = append(out, msql.WithBootstrap())
		return cfg.open(true, append(out, cfg.msqlOptions...)...)
	}
	switch {
	case id.ordinal != 0:
		return join()
	case known && replicas <= 1:
		return bootstrap()
	}
	for {
		node, err := join(msql.WithJoinTimeout(cfg.bootstrapGrace))
		if err == nil {
			return node, nil
		}
		peer, perr := readyPeer(ctx, cfg, id)
		switch {
		case perr != nil:
			log.Warn("could not join a cluster and cannot tell whether one exists; not creating one, retrying",
				"join_error", err, "error", perr)
		case peer != "":
			log.Warn("could not join yet, but a cluster exists because another pod is ready; not creating one, retrying",
				"ready_pod", peer, "join_error", err)
		default:
			log.Info("no existing cluster found; creating one", "waited", cfg.bootstrapGrace, "reason", err)
			return bootstrap()
		}
		select {
		case <-ctx.Done():
			return nil, fmt.Errorf("kmsql: joining the existing cluster: %w (last error: %v)", ctx.Err(), err)
		case <-time.After(time.Second):
		}
	}
}

// readyPeer returns the name of another pod of the StatefulSet that is
// ready, or an empty string when there is none.
func readyPeer(ctx context.Context, cfg *config, id identity) (string, error) {
	ctx, cancel := context.WithTimeout(ctx, lookupTimeout)
	defer cancel()
	sts, err := cfg.client.StatefulSet(ctx, id.namespace, id.statefulSet)
	if err != nil {
		return "", err
	}
	for ordinal := 0; ordinal < sts.Replicas; ordinal++ {
		if ordinal == id.ordinal {
			continue
		}
		name := fmt.Sprintf("%s-%d", id.statefulSet, ordinal)
		pod, err := cfg.client.Pod(ctx, id.namespace, name)
		if err != nil {
			return "", err
		}
		if pod.Ready {
			return name, nil
		}
	}
	return "", nil
}

func (n *Node) startReconciler(enabled bool, interval time.Duration) {
	n.reconcileDone = make(chan struct{})
	if !enabled || interval <= 0 {
		n.cancelReconcile = func() {}
		close(n.reconcileDone)
		return
	}
	ctx, cancel := context.WithCancel(context.Background())
	n.cancelReconcile = cancel
	go n.reconcileLoop(ctx, interval)
}

// stop ends background work and runs the given shutdown step once.
func (n *Node) stop(step func() error) error {
	var err error
	n.stopOnce.Do(func() {
		n.stopped.Store(true)
		n.cancelReconcile()
		<-n.reconcileDone
		err = step()
	})
	return err
}

// Shutdown stops the node, choosing between leaving the cluster and
// keeping the membership.
//
// If the StatefulSet has been scaled down so that this pod is no longer
// wanted, the node leaves the cluster, which keeps the remaining members
// able to form a majority. In every other case (rolling update, eviction,
// node drain, or the Kubernetes API being unreachable) the node keeps its
// membership and resumes it when the pod starts again.
//
// Call Shutdown when the process receives SIGTERM, with a context that
// expires a few seconds before the pod's termination grace period.
func (n *Node) Shutdown(ctx context.Context) error {
	return n.stop(func() error {
		lookupCtx, cancel := context.WithTimeout(ctx, lookupTimeout)
		sts, err := n.client.StatefulSet(lookupCtx, n.id.namespace, n.id.statefulSet)
		cancel()
		if err != nil {
			n.log.Warn("could not read the StatefulSet; keeping the cluster membership", "error", err)
		}
		act := decide(n.id.ordinal, sts.Replicas, err == nil, n.leaveOnZero)
		n.log.Info("shutting down", "action", act.String(), "ordinal", n.id.ordinal, "replicas", sts.Replicas)
		if act == actionLeave {
			return n.m.Leave(ctx)
		}
		return n.m.Close()
	})
}

// Close stops the node and keeps its cluster membership, regardless of the
// state of the StatefulSet. Prefer Shutdown.
func (n *Node) Close() error {
	return n.stop(n.m.Close)
}

// Leave removes the node from the cluster and stops it, regardless of the
// state of the StatefulSet. Prefer Shutdown.
func (n *Node) Leave(ctx context.Context) error {
	return n.stop(func() error { return n.m.Leave(ctx) })
}
