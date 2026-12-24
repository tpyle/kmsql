# Configuration

All settings are passed to `kmsql.Open` as options. None is required inside
a StatefulSet pod, though a data directory should always be set.

## Options

| Option | Default | Purpose |
|---|---|---|
| `WithDataDir(dir)` | msql's default | Directory for the Raft log and snapshots. Use the pod's persistent volume. |
| `WithPort(port)` | `7000` | Port for traffic between pods. Must be the same in all pods. |
| `WithMsqlOptions(opts...)` | none | Options passed to msql: shared secret, TLS, migrations, timeouts, read consistency. Applied after the options kmsql derives, so they override them. |
| `WithBootstrapGrace(d)` | `15s` | How long each attempt of pod 0 to join an existing cluster lasts before it considers creating one. See [How it works](How-It-Works.md). |
| `WithReconcileInterval(d)` | `30s` | How often the leader looks for members whose pods are gone. |
| `WithoutReconcile()` | reconcile on | Never remove members automatically. |
| `WithLeaveOnScaleToZero()` | off | Leave the cluster when the StatefulSet is scaled to zero. By default a scale to zero keeps all memberships so the cluster resumes when scaled up. |
| `WithLogger(l)` | `slog.Default()` | Logger for kmsql and, unless overridden, msql. |

## Detected settings

| Setting | Option | Detected from |
|---|---|---|
| Pod name | `WithPodName` | `POD_NAME` environment variable, then the host name. |
| Namespace | `WithNamespace` | `POD_NAMESPACE` environment variable, then the service account's `namespace` file. |
| StatefulSet | `WithStatefulSet` | The pod name without its `-<ordinal>` suffix. |
| Headless service | `WithHeadlessService` | The StatefulSet's `spec.serviceName`, read from the API. |
| Cluster DNS domain | `WithClusterDomain` | The `svc.<domain>` entry in the search list of `/etc/resolv.conf`, else `cluster.local`. |
| Kubernetes API | `WithKubeClient` | `KUBERNETES_SERVICE_HOST`/`PORT` and the mounted service account token and CA. |

The pod name must have the form `<statefulset>-<ordinal>`; otherwise `Open`
fails with `ErrNotStatefulSetPod`. Set `POD_NAME` through the downward API
if the pod overrides its host name.

Setting `WithHeadlessService` lets a pod start while the Kubernetes API is
unreachable: the StatefulSet lookup at startup becomes optional. Without it
`Open` retries the lookup until its context ends.

## What kmsql sets in msql

| msql option | Value |
|---|---|
| `WithNodeID` | The pod name. |
| `WithBindAddr` | `:<port>` |
| `WithAdvertiseAddr` | `<pod>.<service>.<namespace>.svc.<domain>:<port>` |
| `WithDiscovery` | `discovery.DNS("<service>.<namespace>.svc.<domain>", port)` |
| `WithDataDir` | From `WithDataDir`. |
| `WithLogger` | From `WithLogger`. |
| `WithBootstrap` | Only on pod 0, only when no cluster was found. |

Do not pass `msql.WithBootstrap`, `msql.WithJoin` or `msql.WithNodeID`
through `WithMsqlOptions`; they defeat the logic described in
[How it works](How-It-Works.md). `msql.WithJoinTimeout` is honoured, except
during pod 0's search for an existing cluster, which uses the bootstrap
grace period.

## A custom Kubernetes client

`kube.Client` has two methods, `StatefulSet` and `Pod`. Implement it
to use client-go, to add caching, or in tests:

```go
node, err := kmsql.Open(ctx, kmsql.WithKubeClient(myClient))
```

`kube.New(kube.Config{...})` builds the default client for a custom API
address, token file, CA or `http.Client`.
