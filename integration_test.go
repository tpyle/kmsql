package kmsql

import (
	"context"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/tpyle/msql"
	"github.com/tpyle/msql/discovery"
)

// registry plays the role of the headless service: it lists the addresses
// of the pods that are running.
type registry struct {
	mu    sync.Mutex
	addrs map[string]string
}

func (r *registry) set(pod, addr string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.addrs == nil {
		r.addrs = map[string]string{}
	}
	r.addrs[pod] = addr
}

func (r *registry) drop(pod string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	delete(r.addrs, pod)
}

func (r *registry) Discover(context.Context) ([]string, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	out := make([]string, 0, len(r.addrs))
	for _, a := range r.addrs {
		out = append(out, a)
	}
	return out, nil
}

var _ discovery.Discoverer = (*registry)(nil)

// world is a simulated StatefulSet: a fake Kubernetes API plus the pods
// started so far.
type world struct {
	t    testing.TB
	kube *fakeKube
	reg  *registry
}

func newWorld(t testing.TB, replicas int) *world {
	return &world{t: t, kube: newFakeKube(replicas), reg: &registry{}}
}

// startPod opens a kmsql node as pod app-<ordinal>. Network settings that
// only work inside Kubernetes are overridden through msql options, which is
// also how an application would customise them.
func (w *world) startPod(ordinal int, extra ...Option) (*Node, error) {
	pod := fmt.Sprintf("app-%d", ordinal)
	opts := append([]Option{
		WithPodName(pod),
		WithNamespace("ns"),
		WithClusterDomain("cluster.local"),
		WithKubeClient(w.kube),
		WithBootstrapGrace(time.Second),
		WithReconcileInterval(50 * time.Millisecond),
		WithLogger(quiet),
		WithMsqlOptions(
			msql.WithInMemory(),
			msql.WithBindAddr("127.0.0.1:0"),
			msql.WithAdvertiseAddr(""),
			msql.WithDiscovery(w.reg),
			msql.WithHeartbeatTimeout(150*time.Millisecond),
			msql.WithElectionTimeout(150*time.Millisecond),
			msql.WithJoinTimeout(20*time.Second),
		),
	}, extra...)
	n, err := Open(context.Background(), opts...)
	if err != nil {
		return nil, err
	}
	w.reg.set(pod, n.Addr())
	// The pod exists and, Open having returned, passes its readiness probe.
	w.kube.set(func(f *fakeKube) { f.pods[pod] = true; f.ready[pod] = true })
	w.t.Cleanup(func() { _ = n.Close() })
	return n, nil
}

func (w *world) mustStart(ordinal int, extra ...Option) *Node {
	w.t.Helper()
	n, err := w.startPod(ordinal, extra...)
	if err != nil {
		w.t.Fatalf("start pod %d: %v", ordinal, err)
	}
	return n
}

// deletePod makes the pod disappear from the simulated API and DNS.
func (w *world) deletePod(ordinal int) {
	pod := fmt.Sprintf("app-%d", ordinal)
	w.reg.drop(pod)
	w.kube.set(func(f *fakeKube) { delete(f.pods, pod); delete(f.ready, pod) })
}

func eventually(t testing.TB, what string, check func() bool) {
	t.Helper()
	deadline := time.Now().Add(20 * time.Second)
	for time.Now().Before(deadline) {
		if check() {
			return
		}
		time.Sleep(20 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for %s", what)
}

func memberCount(n *Node) int {
	m, err := n.Members()
	if err != nil {
		return -1
	}
	return len(m)
}

func linear() context.Context {
	return msql.WithConsistency(context.Background(), msql.ReadLinearizable)
}

func rowCount(t testing.TB, n *Node) int {
	t.Helper()
	var c int
	if err := n.DB().QueryRowContext(linear(), "SELECT count(*) FROM t").Scan(&c); err != nil {
		t.Fatal(err)
	}
	return c
}

func TestStatefulSetLifecycle(t *testing.T) {
	w := newWorld(t, 3)

	// Pods start in parallel, as with podManagementPolicy: Parallel.
	nodes := make([]*Node, 3)
	errs := make([]error, 3)
	var wg sync.WaitGroup
	for i := range nodes {
		wg.Add(1)
		go func() {
			defer wg.Done()
			nodes[i], errs[i] = w.startPod(i)
		}()
	}
	wg.Wait()
	for i, err := range errs {
		if err != nil {
			t.Fatalf("pod %d: %v", i, err)
		}
	}
	for i, n := range nodes {
		if n.ID() != fmt.Sprintf("app-%d", i) {
			t.Fatalf("node ID %q", n.ID())
		}
		eventually(t, "three members", func() bool { return memberCount(n) == 3 })
		eventually(t, "readiness", n.Ready)
	}
	if _, err := nodes[1].DB().Exec("CREATE TABLE t(id INTEGER PRIMARY KEY)"); err != nil {
		t.Fatal(err)
	}
	if _, err := nodes[2].DB().Exec("INSERT INTO t VALUES(1)"); err != nil {
		t.Fatal(err)
	}

	// Scale up to five.
	w.kube.set(func(f *fakeKube) { f.replicas = 5 })
	nodes = append(nodes, w.mustStart(3), w.mustStart(4))
	eventually(t, "five members", func() bool { return memberCount(nodes[0]) == 5 })
	if got := rowCount(t, nodes[4]); got != 1 {
		t.Fatalf("new pod has %d rows", got)
	}

	// A rolling restart: the pod is not scaled away, so it keeps its
	// membership.
	if err := nodes[1].Shutdown(context.Background()); err != nil {
		t.Fatal(err)
	}
	time.Sleep(200 * time.Millisecond)
	if got := memberCount(nodes[0]); got != 5 {
		t.Fatalf("a restarting pod must stay a member, have %d members", got)
	}
	nodes[1] = w.mustStart(1)
	eventually(t, "restarted pod to catch up", func() bool { return nodes[1].Ready() && memberCount(nodes[1]) == 5 })

	// Scale down to three: Kubernetes lowers the replica count, then
	// terminates the highest ordinals.
	w.kube.set(func(f *fakeKube) { f.replicas = 3 })
	for _, i := range []int{4, 3} {
		if err := nodes[i].Shutdown(context.Background()); err != nil {
			t.Fatalf("shutdown pod %d: %v", i, err)
		}
		w.deletePod(i)
	}
	eventually(t, "three members after scale-down", func() bool { return memberCount(nodes[0]) == 3 })
	if _, err := nodes[0].DB().Exec("INSERT INTO t VALUES(2)"); err != nil {
		t.Fatal(err)
	}
	if got := rowCount(t, nodes[2]); got != 2 {
		t.Fatalf("got %d rows", got)
	}
}

func TestReconcilerRemovesKilledPod(t *testing.T) {
	w := newWorld(t, 3)
	nodes := []*Node{w.mustStart(0), w.mustStart(1), w.mustStart(2)}
	eventually(t, "three members", func() bool { return memberCount(nodes[0]) == 3 })

	// Pod 2 is scaled away but killed before it can leave.
	w.kube.set(func(f *fakeKube) { f.replicas = 2 })
	if err := nodes[2].Close(); err != nil {
		t.Fatal(err)
	}
	// While the pod object still exists nothing is removed.
	time.Sleep(300 * time.Millisecond)
	if got := memberCount(nodes[0]); got != 3 {
		t.Fatalf("member removed while its pod still exists: %d members", got)
	}
	w.deletePod(2)
	eventually(t, "the stale member to be removed", func() bool { return memberCount(nodes[0]) == 2 && memberCount(nodes[1]) == 2 })
}

func TestReconcilerLeavesRestartingPodsAlone(t *testing.T) {
	w := newWorld(t, 3)
	nodes := []*Node{w.mustStart(0), w.mustStart(1), w.mustStart(2)}
	eventually(t, "three members", func() bool { return memberCount(nodes[0]) == 3 })
	// Pod 2 crashes and its pod object is gone for a while, but the
	// StatefulSet still wants three replicas.
	if err := nodes[2].Close(); err != nil {
		t.Fatal(err)
	}
	w.deletePod(2)
	time.Sleep(400 * time.Millisecond)
	if got := memberCount(nodes[0]); got != 3 {
		t.Fatalf("a member below the replica count was removed: %d members", got)
	}
}

func TestBootstrapGuard(t *testing.T) {
	t.Run("single replica bootstraps without waiting", func(t *testing.T) {
		w := newWorld(t, 1)
		start := time.Now()
		n := w.mustStart(0, WithBootstrapGrace(30*time.Second))
		if time.Since(start) > 10*time.Second {
			t.Fatalf("waited %s", time.Since(start))
		}
		eventually(t, "leadership", n.IsLeader)
	})

	t.Run("first pod of a new cluster bootstraps after the grace period", func(t *testing.T) {
		w := newWorld(t, 3)
		n := w.mustStart(0)
		eventually(t, "leadership", n.IsLeader)
		if got := memberCount(n); got != 1 {
			t.Fatalf("members: %d", got)
		}
	})

	t.Run("pod 0 without data joins the existing cluster", func(t *testing.T) {
		w := newWorld(t, 3)
		nodes := []*Node{w.mustStart(0), w.mustStart(1), w.mustStart(2)}
		eventually(t, "three members", func() bool { return memberCount(nodes[0]) == 3 })
		if _, err := nodes[0].DB().Exec("CREATE TABLE t(id INTEGER PRIMARY KEY); INSERT INTO t VALUES(1)"); err != nil {
			t.Fatal(err)
		}
		// Pod 0 dies and loses its volume (the nodes are in-memory).
		if err := nodes[0].Close(); err != nil {
			t.Fatal(err)
		}
		w.reg.drop("app-0")
		fresh := w.mustStart(0, WithBootstrapGrace(15*time.Second))
		// It must be part of the old cluster, not a new one of its own.
		eventually(t, "pod 0 to rejoin", func() bool { return memberCount(fresh) == 3 && fresh.Ready() })
		if got := rowCount(t, fresh); got != 1 {
			t.Fatalf("pod 0 does not see the cluster's data: %d rows", got)
		}
		if got := memberCount(nodes[1]); got != 3 {
			t.Fatalf("members seen by pod 1: %d", got)
		}
	})
}

func TestScaleToZeroKeepsMembership(t *testing.T) {
	w := newWorld(t, 2)
	nodes := []*Node{w.mustStart(0), w.mustStart(1)}
	eventually(t, "two members", func() bool { return memberCount(nodes[0]) == 2 })
	w.kube.set(func(f *fakeKube) { f.replicas = 0 })
	if err := nodes[1].Shutdown(context.Background()); err != nil {
		t.Fatal(err)
	}
	time.Sleep(200 * time.Millisecond)
	if got := memberCount(nodes[0]); got != 2 {
		t.Fatalf("scale to zero must keep the membership, have %d members", got)
	}
}
