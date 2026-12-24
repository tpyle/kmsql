package kmsql

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"reflect"
	"sync"
	"testing"
	"time"

	"github.com/tpyle/msql"

	"github.com/tpyle/kmsql/kube"
)

var quiet = slog.New(slog.NewTextHandler(io.Discard, nil))

// fakeKube is an in-memory kube.Client.
type fakeKube struct {
	mu       sync.Mutex
	replicas int
	service  string
	stsErr   error
	podErr   error
	pods     map[string]bool
	ready    map[string]bool
	stsCalls int
}

func newFakeKube(replicas int, pods ...string) *fakeKube {
	f := &fakeKube{replicas: replicas, service: "app-headless", pods: map[string]bool{}, ready: map[string]bool{}}
	for _, p := range pods {
		f.pods[p] = true
	}
	return f
}

func (f *fakeKube) StatefulSet(context.Context, string, string) (kube.StatefulSet, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.stsCalls++
	if f.stsErr != nil {
		return kube.StatefulSet{}, f.stsErr
	}
	return kube.StatefulSet{Replicas: f.replicas, ServiceName: f.service}, nil
}

func (f *fakeKube) Pod(_ context.Context, _, name string) (kube.Pod, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.podErr != nil {
		return kube.Pod{}, f.podErr
	}
	return kube.Pod{Exists: f.pods[name], Ready: f.pods[name] && f.ready[name]}, nil
}

func (f *fakeKube) set(fn func(*fakeKube)) {
	f.mu.Lock()
	defer f.mu.Unlock()
	fn(f)
}

// fakeMember is an in-memory stand-in for an msql node.
type fakeMember struct {
	mu         sync.Mutex
	leader     bool
	leaderAddr string
	members    []msql.Member
	membersErr error
	removeErr  error
	removed    []string
	left       int
	closed     int
}

func (f *fakeMember) IsLeader() bool { f.mu.Lock(); defer f.mu.Unlock(); return f.leader }
func (f *fakeMember) Leader() (string, string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return "x", f.leaderAddr
}
func (f *fakeMember) Members() ([]msql.Member, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]msql.Member(nil), f.members...), f.membersErr
}
func (f *fakeMember) Remove(_ context.Context, id string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.removeErr != nil {
		return f.removeErr
	}
	f.removed = append(f.removed, id)
	return nil
}
func (f *fakeMember) Leave(context.Context) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.left++
	return nil
}
func (f *fakeMember) Close() error { f.mu.Lock(); defer f.mu.Unlock(); f.closed++; return nil }

func memberList(ids ...string) []msql.Member {
	out := make([]msql.Member, len(ids))
	for i, id := range ids {
		out[i] = msql.Member{ID: id, Voter: true}
	}
	return out
}

// fakeNode builds a Node around fakes, as pod app-<ordinal>.
func fakeNode(ordinal int, m *fakeMember, k *fakeKube) *Node {
	n := &Node{
		m:      m,
		client: k,
		log:    quiet,
		id:     identity{pod: "app-" + string(rune('0'+ordinal)), statefulSet: "app", ordinal: ordinal, namespace: "ns", domain: "cluster.local"},
	}
	n.startReconciler(false, 0)
	return n
}

func TestParsePodName(t *testing.T) {
	cases := []struct {
		in      string
		sts     string
		ordinal int
		ok      bool
	}{
		{"app-0", "app", 0, true},
		{"my-app-12", "my-app", 12, true},
		{"a-b-c-3", "a-b-c", 3, true},
		{"app", "", 0, false},
		{"app-", "", 0, false},
		{"-1", "", 0, false},
		{"app-x", "", 0, false},
		{"app-1a", "", 0, false},
		{"app-+1", "", 0, false},
		{"app-99999999999999999999999", "", 0, false},
		{"", "", 0, false},
	}
	for _, tc := range cases {
		sts, ordinal, err := parsePodName(tc.in)
		if (err == nil) != tc.ok || sts != tc.sts || ordinal != tc.ordinal {
			t.Errorf("%q: got (%q, %d, %v)", tc.in, sts, ordinal, err)
		}
		if err != nil && !errors.Is(err, ErrNotStatefulSetPod) {
			t.Errorf("%q: error %v is not ErrNotStatefulSetPod", tc.in, err)
		}
	}
}

func TestClusterDomainFromResolvConf(t *testing.T) {
	cases := map[string]string{
		"search ns.svc.cluster.local svc.cluster.local cluster.local\nnameserver 10.96.0.10\noptions ndots:5\n": "cluster.local",
		"nameserver 1.1.1.1\nsearch prod.svc.k8s.example.org svc.k8s.example.org. k8s.example.org":              "k8s.example.org",
		"search example.com\n": "",
		"search svc.\n":        "",
		"search\n":             "",
		"# search svc.x\n":     "",
		"":                     "",
	}
	for in, want := range cases {
		if got := clusterDomainFromResolvConf(in); got != want {
			t.Errorf("%q: got %q want %q", in, got, want)
		}
	}
}

func TestResolveIdentity(t *testing.T) {
	files := map[string]string{
		kube.DefaultNamespaceFile: "prod\n",
		resolvConfFile:            "search prod.svc.corp.local svc.corp.local corp.local\n",
	}
	env := map[string]string{}
	sys := system{
		hostname: func() (string, error) { return "db-2", nil },
		readFile: func(name string) ([]byte, error) {
			if v, ok := files[name]; ok {
				return []byte(v), nil
			}
			return nil, os.ErrNotExist
		},
		getenv: func(k string) string { return env[k] },
	}

	id, err := resolveIdentity(&config{sys: sys})
	want := identity{pod: "db-2", statefulSet: "db", ordinal: 2, namespace: "prod", domain: "corp.local"}
	if err != nil || id != want {
		t.Fatalf("detected: %+v, %v", id, err)
	}
	if got := id.advertiseAddr("db-hl", 7000); got != "db-2.db-hl.prod.svc.corp.local:7000" {
		t.Fatalf("advertise address: %s", got)
	}
	if got := id.serviceHost("db-hl"); got != "db-hl.prod.svc.corp.local" {
		t.Fatalf("service host: %s", got)
	}

	// Environment variables win over detection, options win over both.
	env["POD_NAME"], env["POD_NAMESPACE"] = "web-5", "staging"
	id, err = resolveIdentity(&config{sys: sys})
	if err != nil || id.pod != "web-5" || id.namespace != "staging" || id.ordinal != 5 {
		t.Fatalf("from env: %+v, %v", id, err)
	}
	id, err = resolveIdentity(&config{sys: sys, podName: "x-1", namespace: "n", statefulSet: "custom", clusterDomain: "d"})
	want = identity{pod: "x-1", statefulSet: "custom", ordinal: 1, namespace: "n", domain: "d"}
	if err != nil || id != want {
		t.Fatalf("from options: %+v, %v", id, err)
	}

	// Fallbacks and failures.
	env = map[string]string{}
	delete(files, resolvConfFile)
	if id, err = resolveIdentity(&config{sys: sys}); err != nil || id.domain != "cluster.local" {
		t.Fatalf("default domain: %+v, %v", id, err)
	}
	files[kube.DefaultNamespaceFile] = "  \n"
	if _, err = resolveIdentity(&config{sys: sys}); err == nil {
		t.Fatal("expected an error for an empty namespace")
	}
	delete(files, kube.DefaultNamespaceFile)
	if _, err = resolveIdentity(&config{sys: sys}); err == nil {
		t.Fatal("expected an error without a namespace")
	}
	sys.hostname = func() (string, error) { return "not-a-pod", nil }
	if _, err = resolveIdentity(&config{sys: sys, namespace: "n"}); !errors.Is(err, ErrNotStatefulSetPod) {
		t.Fatalf("got %v", err)
	}
	sys.hostname = func() (string, error) { return "", errors.New("no hostname") }
	if _, err = resolveIdentity(&config{sys: sys, namespace: "n"}); err == nil {
		t.Fatal("expected an error without a host name")
	}
}

func TestDecide(t *testing.T) {
	cases := []struct {
		ordinal, replicas  int
		known, leaveOnZero bool
		want               action
	}{
		{0, 3, true, false, actionClose},
		{2, 3, true, false, actionClose},
		{3, 3, true, false, actionLeave},
		{4, 3, true, false, actionLeave},
		{1, 1, true, false, actionLeave},
		{0, 1, true, false, actionClose},
		{0, 0, true, false, actionClose},
		{2, 0, true, false, actionClose},
		{0, 0, true, true, actionLeave},
		{2, 0, true, true, actionLeave},
		{4, 0, false, false, actionClose},
		{4, 3, false, true, actionClose},
	}
	for _, tc := range cases {
		if got := decide(tc.ordinal, tc.replicas, tc.known, tc.leaveOnZero); got != tc.want {
			t.Errorf("decide(%d, %d, %v, %v) = %s, want %s", tc.ordinal, tc.replicas, tc.known, tc.leaveOnZero, got, tc.want)
		}
	}
	if actionLeave.String() != "leave" || actionClose.String() != "close" {
		t.Fatal("action names")
	}
}

func TestShutdownDecision(t *testing.T) {
	ctx := context.Background()
	cases := []struct {
		name      string
		ordinal   int
		replicas  int
		stsErr    error
		leaveZero bool
		wantLeave bool
	}{
		{"restart", 1, 3, nil, false, false},
		{"scaled away", 3, 3, nil, false, true},
		{"api down", 3, 3, errors.New("api down"), false, false},
		{"scale to zero keeps membership", 1, 0, nil, false, false},
		{"scale to zero leaves when asked", 1, 0, nil, true, true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			m, k := &fakeMember{}, newFakeKube(tc.replicas)
			k.stsErr = tc.stsErr
			n := fakeNode(tc.ordinal, m, k)
			n.leaveOnZero = tc.leaveZero
			if err := n.Shutdown(ctx); err != nil {
				t.Fatal(err)
			}
			if (m.left == 1) != tc.wantLeave || (m.closed == 1) == tc.wantLeave {
				t.Fatalf("left=%d closed=%d", m.left, m.closed)
			}
			// Further shutdown calls of any kind do nothing.
			_ = n.Shutdown(ctx)
			_ = n.Close()
			_ = n.Leave(ctx)
			if m.left+m.closed != 1 {
				t.Fatalf("shutdown ran more than once: left=%d closed=%d", m.left, m.closed)
			}
		})
	}
}

func TestExplicitCloseAndLeave(t *testing.T) {
	m := &fakeMember{}
	n := fakeNode(5, m, newFakeKube(3))
	if err := n.Close(); err != nil || m.closed != 1 || m.left != 0 {
		t.Fatalf("close: %v %+v", err, m)
	}
	m = &fakeMember{}
	n = fakeNode(0, m, newFakeKube(3))
	if err := n.Leave(context.Background()); err != nil || m.left != 1 || m.closed != 0 {
		t.Fatalf("leave: %v %+v", err, m)
	}
}

func TestReconcileOnce(t *testing.T) {
	ctx := context.Background()
	all := memberList("app-0", "app-1", "app-2", "app-3", "app-4", "other-9", "standalone", "app-x")

	t.Run("removes only absent pods above the replica count", func(t *testing.T) {
		m := &fakeMember{leader: true, members: all}
		k := newFakeKube(3, "app-0", "app-1", "app-3") // app-2 restarting, app-3 terminating, app-4 gone
		removed, err := fakeNode(0, m, k).reconcileOnce(ctx)
		if err != nil || !reflect.DeepEqual(removed, []string{"app-4"}) || !reflect.DeepEqual(m.removed, []string{"app-4"}) {
			t.Fatalf("removed %v (%v), err %v", removed, m.removed, err)
		}
	})
	t.Run("followers do nothing", func(t *testing.T) {
		m := &fakeMember{leader: false, members: all}
		k := newFakeKube(3)
		if removed, err := fakeNode(0, m, k).reconcileOnce(ctx); err != nil || removed != nil || k.stsCalls != 0 {
			t.Fatalf("removed %v err %v calls %d", removed, err, k.stsCalls)
		}
	})
	t.Run("never removes itself", func(t *testing.T) {
		m := &fakeMember{leader: true, members: all}
		removed, err := fakeNode(4, m, newFakeKube(3, "app-3")).reconcileOnce(ctx)
		if err != nil || len(removed) != 0 {
			t.Fatalf("removed %v err %v", removed, err)
		}
	})
	t.Run("scale to zero removes nothing", func(t *testing.T) {
		m := &fakeMember{leader: true, members: all}
		if removed, err := fakeNode(0, m, newFakeKube(0)).reconcileOnce(ctx); err != nil || len(removed) != 0 {
			t.Fatalf("removed %v err %v", removed, err)
		}
	})
	t.Run("errors remove nothing", func(t *testing.T) {
		boom := errors.New("boom")
		m := &fakeMember{leader: true, members: all}
		k := newFakeKube(3)
		k.stsErr = boom
		if removed, err := fakeNode(0, m, k).reconcileOnce(ctx); !errors.Is(err, boom) || len(removed) != 0 {
			t.Fatalf("statefulset error: %v %v", removed, err)
		}
		k = newFakeKube(3)
		k.podErr = boom
		if removed, err := fakeNode(0, m, k).reconcileOnce(ctx); !errors.Is(err, boom) || len(removed) != 0 {
			t.Fatalf("pod error: %v %v", removed, err)
		}
		m = &fakeMember{leader: true, membersErr: boom}
		if removed, err := fakeNode(0, m, newFakeKube(3)).reconcileOnce(ctx); !errors.Is(err, boom) || len(removed) != 0 {
			t.Fatalf("members error: %v %v", removed, err)
		}
		m = &fakeMember{leader: true, members: all, removeErr: boom}
		if removed, err := fakeNode(0, m, newFakeKube(3)).reconcileOnce(ctx); !errors.Is(err, boom) || len(removed) != 0 {
			t.Fatalf("remove error: %v %v", removed, err)
		}
	})
}

func TestReconcileLoopAndShutdownRace(t *testing.T) {
	m := &fakeMember{leader: true, members: memberList("app-0", "app-1", "app-7")}
	k := newFakeKube(2, "app-0", "app-1")
	n := &Node{m: m, client: k, log: quiet, id: identity{pod: "app-0", statefulSet: "app", namespace: "ns"}}
	n.startReconciler(true, 2*time.Millisecond)
	deadline := time.Now().Add(5 * time.Second)
	for {
		m.mu.Lock()
		done := len(m.removed) > 0
		m.mu.Unlock()
		if done {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("the reconciler never removed the stale member")
		}
		time.Sleep(time.Millisecond)
	}
	// Errors are logged, not fatal.
	k.set(func(f *fakeKube) { f.stsErr = errors.New("api down") })
	time.Sleep(10 * time.Millisecond)

	// Many concurrent shutdowns: exactly one takes effect and the loop is
	// stopped before the node is closed.
	var wg sync.WaitGroup
	for i := 0; i < 8; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			_ = n.Shutdown(context.Background())
		}()
	}
	wg.Wait()
	select {
	case <-n.reconcileDone:
	default:
		t.Fatal("reconciler still running after shutdown")
	}
	if m.left+m.closed != 1 {
		t.Fatalf("left=%d closed=%d", m.left, m.closed)
	}
}

func TestHealthHandlers(t *testing.T) {
	m := &fakeMember{}
	n := fakeNode(0, m, newFakeKube(3))
	get := func(h http.Handler) int {
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, httptest.NewRequest("GET", "/", nil))
		return rec.Code
	}
	if n.Ready() || get(n.ReadyHandler()) != http.StatusServiceUnavailable {
		t.Fatal("ready without a leader")
	}
	if get(n.LiveHandler()) != http.StatusOK {
		t.Fatal("a node without a leader is still alive")
	}
	m.mu.Lock()
	m.leaderAddr = "app-1:7000"
	m.mu.Unlock()
	if !n.Ready() || get(n.ReadyHandler()) != http.StatusOK {
		t.Fatal("not ready with a leader")
	}
	_ = n.Close()
	if n.Ready() || get(n.ReadyHandler()) != http.StatusServiceUnavailable || get(n.LiveHandler()) != http.StatusServiceUnavailable {
		t.Fatal("a stopped node must report unhealthy")
	}
}

func TestOpenValidationAndLookup(t *testing.T) {
	ctx := context.Background()
	never := func(bool, ...msql.Option) (*msql.Node, error) { return nil, errors.New("open reached") }
	withOpen := func(c *config) { c.open = never }
	base := []Option{WithPodName("app-1"), WithNamespace("ns"), WithLogger(quiet), withOpen, nil}

	if _, err := Open(ctx, append(base, WithPort(0), WithKubeClient(newFakeKube(3)))...); err == nil {
		t.Fatal("expected an invalid port error")
	}
	if _, err := Open(ctx, WithPodName("nope"), WithNamespace("ns")); !errors.Is(err, ErrNotStatefulSetPod) {
		t.Fatalf("got %v", err)
	}
	t.Setenv("KUBERNETES_SERVICE_HOST", "")
	if _, err := Open(ctx, base...); !errors.Is(err, kube.ErrNotInCluster) {
		t.Fatalf("got %v", err)
	}

	// The StatefulSet has no headless service.
	k := newFakeKube(3)
	k.service = ""
	if _, err := Open(ctx, append(base, WithKubeClient(k))...); err == nil || err.Error() == "open reached" {
		t.Fatalf("got %v", err)
	}

	// The lookup is retried until the context ends.
	k = newFakeKube(3)
	k.stsErr = errors.New("api down")
	short, cancel := context.WithTimeout(ctx, 700*time.Millisecond)
	defer cancel()
	if _, err := Open(short, append(base, WithKubeClient(k))...); err == nil || err.Error() == "open reached" {
		t.Fatalf("got %v", err)
	}
	if k.stsCalls < 2 {
		t.Fatalf("expected retries, got %d calls", k.stsCalls)
	}

	// With the service configured the API is optional at startup.
	k = newFakeKube(3)
	k.stsErr = errors.New("api down")
	if _, err := Open(ctx, append(base, WithKubeClient(k), WithHeadlessService("svc"))...); err == nil || err.Error() != "open reached" {
		t.Fatalf("got %v", err)
	}
	if k.stsCalls != 1 {
		t.Fatalf("expected a single attempt, got %d", k.stsCalls)
	}
}

// openRecorder is a fake for config.open that fails every attempt and
// records whether it was a join or a bootstrap.
type openRecorder struct {
	mu         sync.Mutex
	joins      int
	bootstraps int
	joinErr    error
}

func (o *openRecorder) open(bootstrap bool, _ ...msql.Option) (*msql.Node, error) {
	o.mu.Lock()
	defer o.mu.Unlock()
	if bootstrap {
		o.bootstraps++
		return nil, errors.New("bootstrap attempted")
	}
	o.joins++
	return nil, o.joinErr
}

func (o *openRecorder) counts() (joins, bootstraps int) {
	o.mu.Lock()
	defer o.mu.Unlock()
	return o.joins, o.bootstraps
}

var pod0 = identity{pod: "app-0", statefulSet: "app", ordinal: 0, namespace: "ns", domain: "d"}

func guardConfig(k *fakeKube, rec *openRecorder) *config {
	return &config{port: 7000, bootstrapGrace: time.Millisecond, logger: quiet, client: k, open: rec.open}
}

func TestOpenNodeAttempts(t *testing.T) {
	failing := errors.New("no cluster")
	cases := []struct {
		name                 string
		ordinal, replicas    int
		known                bool
		joinErr              error
		wantJoins, wantBoots int
	}{
		{"other ordinals only join", 2, 3, true, failing, 1, 0},
		{"a single replica bootstraps directly", 0, 1, true, failing, 0, 1},
		{"a successful join needs no bootstrap", 0, 3, true, nil, 1, 0},
		{"a failed join without ready peers is followed by a bootstrap", 0, 3, true, failing, 1, 1},
		{"an unknown replica count does not skip the join attempt", 0, 1, false, failing, 1, 1},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			rec := &openRecorder{joinErr: tc.joinErr}
			id := pod0
			id.ordinal = tc.ordinal
			id.pod = fmt.Sprintf("app-%d", tc.ordinal)
			_, _ = openNode(context.Background(), guardConfig(newFakeKube(tc.replicas), rec), id, "svc", tc.replicas, tc.known, quiet)
			if joins, boots := rec.counts(); joins != tc.wantJoins || boots != tc.wantBoots {
				t.Fatalf("joins=%d bootstraps=%d", joins, boots)
			}
		})
	}
}

// TestNoBootstrapWhileClusterExists checks the rule that protects against a
// second cluster: pod 0 never bootstraps while another pod is ready or
// while it cannot find out.
func TestNoBootstrapWhileClusterExists(t *testing.T) {
	failing := errors.New("cannot join yet")

	t.Run("a ready peer blocks the bootstrap until the context ends", func(t *testing.T) {
		k := newFakeKube(3, "app-0", "app-1", "app-2")
		k.ready["app-2"] = true
		rec := &openRecorder{joinErr: failing}
		ctx, cancel := context.WithTimeout(context.Background(), 1500*time.Millisecond)
		defer cancel()
		_, err := openNode(ctx, guardConfig(k, rec), pod0, "svc", 3, true, quiet)
		if !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("got %v", err)
		}
		if joins, boots := rec.counts(); joins < 2 || boots != 0 {
			t.Fatalf("joins=%d bootstraps=%d", joins, boots)
		}
	})

	t.Run("an unreachable API blocks the bootstrap", func(t *testing.T) {
		for _, breakIt := range []func(*fakeKube){
			func(f *fakeKube) { f.stsErr = errors.New("api down") },
			func(f *fakeKube) { f.podErr = errors.New("forbidden") },
		} {
			k := newFakeKube(3, "app-0", "app-1", "app-2")
			breakIt(k)
			rec := &openRecorder{joinErr: failing}
			ctx, cancel := context.WithTimeout(context.Background(), 300*time.Millisecond)
			_, err := openNode(ctx, guardConfig(k, rec), pod0, "svc", 3, true, quiet)
			cancel()
			if !errors.Is(err, context.DeadlineExceeded) {
				t.Fatalf("got %v", err)
			}
			if _, boots := rec.counts(); boots != 0 {
				t.Fatalf("bootstraps=%d", boots)
			}
		}
	})

	t.Run("the bootstrap happens once no peer is ready", func(t *testing.T) {
		k := newFakeKube(3, "app-0", "app-1", "app-2")
		k.ready["app-1"] = true
		rec := &openRecorder{joinErr: failing}
		go func() {
			time.Sleep(200 * time.Millisecond)
			k.set(func(f *fakeKube) { f.ready["app-1"] = false })
		}()
		ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
		defer cancel()
		_, _ = openNode(ctx, guardConfig(k, rec), pod0, "svc", 3, true, quiet)
		if joins, boots := rec.counts(); joins < 2 || boots != 1 {
			t.Fatalf("joins=%d bootstraps=%d", joins, boots)
		}
	})
}

func TestReadyPeer(t *testing.T) {
	id := identity{pod: "app-0", statefulSet: "app", ordinal: 0, namespace: "ns"}
	k := newFakeKube(3, "app-0", "app-1", "app-2", "app-5")
	k.ready["app-0"] = true // itself does not count
	k.ready["app-5"] = true // beyond the replica count: not looked at
	cfg := &config{client: k}
	if peer, err := readyPeer(context.Background(), cfg, id); err != nil || peer != "" {
		t.Fatalf("got %q, %v", peer, err)
	}
	k.set(func(f *fakeKube) { f.ready["app-2"] = true })
	if peer, err := readyPeer(context.Background(), cfg, id); err != nil || peer != "app-2" {
		t.Fatalf("got %q, %v", peer, err)
	}
}

func BenchmarkReconcileOnce(b *testing.B) {
	m := &fakeMember{leader: true, members: memberList("app-0", "app-1", "app-2", "app-3", "app-4")}
	n := fakeNode(0, m, newFakeKube(5, "app-0", "app-1", "app-2", "app-3", "app-4"))
	for b.Loop() {
		if _, err := n.reconcileOnce(context.Background()); err != nil {
			b.Fatal(err)
		}
	}
}
