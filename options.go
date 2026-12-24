package kmsql

import (
	"log/slog"
	"time"

	"github.com/tpyle/msql"

	"github.com/tpyle/kmsql/kube"
)

// Defaults for options that are not set.
const (
	// DefaultPort is the port used for traffic between nodes.
	DefaultPort = 7000
	// DefaultBootstrapGrace is how long each attempt of ordinal 0 to join
	// an existing cluster lasts before it considers creating a new one.
	DefaultBootstrapGrace = 15 * time.Second
	// DefaultReconcileInterval is how often the leader looks for members
	// whose pods are gone.
	DefaultReconcileInterval = 30 * time.Second
)

// config collects everything set through options.
type config struct {
	dataDir           string
	port              int
	msqlOptions       []msql.Option
	client            kube.Client
	podName           string
	namespace         string
	statefulSet       string
	service           string
	clusterDomain     string
	bootstrapGrace    time.Duration
	reconcileInterval time.Duration
	reconcile         bool
	leaveOnZero       bool
	logger            *slog.Logger

	// sys and open are replaced in tests. bootstrap tells open whether the
	// options create a new cluster.
	sys  system
	open func(bootstrap bool, opts ...msql.Option) (*msql.Node, error)
}

// Option configures Open.
type Option func(*config)

// WithDataDir sets the directory for the node's data. It should be a
// persistent volume from the StatefulSet's volumeClaimTemplates.
func WithDataDir(dir string) Option { return func(c *config) { c.dataDir = dir } }

// WithPort sets the port for traffic between nodes. The default is
// DefaultPort. All pods must use the same port.
func WithPort(port int) Option { return func(c *config) { c.port = port } }

// WithMsqlOptions passes options through to msql, for example a shared
// secret, TLS, migrations or timeouts. They are applied after the options
// kmsql derives from the pod's environment and therefore override them.
func WithMsqlOptions(opts ...msql.Option) Option {
	return func(c *config) { c.msqlOptions = append(c.msqlOptions, opts...) }
}

// WithKubeClient sets the client used to read the StatefulSet and pods.
// The default is kube.InCluster, which authenticates as the pod's service
// account.
func WithKubeClient(client kube.Client) Option { return func(c *config) { c.client = client } }

// WithPodName sets the name of the pod. By default it is taken from the
// POD_NAME environment variable or, failing that, the host name, which
// Kubernetes sets to the pod name.
func WithPodName(name string) Option { return func(c *config) { c.podName = name } }

// WithNamespace sets the namespace of the pod. By default it is taken from
// the POD_NAMESPACE environment variable or the service account files
// mounted into the pod.
func WithNamespace(namespace string) Option { return func(c *config) { c.namespace = namespace } }

// WithStatefulSet sets the name of the StatefulSet. By default it is the
// pod name without its ordinal suffix.
func WithStatefulSet(name string) Option { return func(c *config) { c.statefulSet = name } }

// WithHeadlessService sets the name of the headless service governing the
// StatefulSet. By default it is read from the StatefulSet's
// spec.serviceName. Setting it lets the node start while the Kubernetes API
// is unavailable.
func WithHeadlessService(name string) Option { return func(c *config) { c.service = name } }

// WithClusterDomain sets the DNS domain of the cluster. By default it is
// derived from the pod's DNS search path, falling back to "cluster.local".
func WithClusterDomain(domain string) Option { return func(c *config) { c.clusterDomain = domain } }

// WithBootstrapGrace sets how long the pod with ordinal 0 tries to join an
// existing cluster before it considers creating a new one. It creates one
// only if, after that time, no other pod of the StatefulSet is ready;
// otherwise it tries again. This protects against creating a second
// cluster when pod 0 has lost its volume while the other pods are still
// running. The default is DefaultBootstrapGrace.
func WithBootstrapGrace(d time.Duration) Option { return func(c *config) { c.bootstrapGrace = d } }

// WithReconcileInterval sets how often the leader checks for members whose
// pods no longer exist. The default is DefaultReconcileInterval.
func WithReconcileInterval(d time.Duration) Option {
	return func(c *config) { c.reconcileInterval = d }
}

// WithoutReconcile disables the removal of members whose pods are gone.
// Such members then have to be removed by other means, with
// msql.Node.Remove.
func WithoutReconcile() Option { return func(c *config) { c.reconcile = false } }

// WithLeaveOnScaleToZero makes pods leave the cluster when the StatefulSet
// is scaled to zero replicas. By default a scale to zero is treated like a
// restart: pods keep their membership so the cluster resumes unchanged when
// it is scaled up again.
func WithLeaveOnScaleToZero() Option { return func(c *config) { c.leaveOnZero = true } }

// WithLogger sets the logger used by kmsql and, unless overridden through
// WithMsqlOptions, by msql. The default is slog.Default.
func WithLogger(l *slog.Logger) Option { return func(c *config) { c.logger = l } }
