# kmsql

Run [msql](https://github.com/tpyle/msql) in a Kubernetes StatefulSet.

msql replicates an embedded SQL database between the instances of a program
with Raft, behind Go's `database/sql`. It knows nothing about Kubernetes.
kmsql adds the Kubernetes part:

- node identity, addresses and peer discovery are derived from the pod;
- the first pod creates the cluster, guarded against creating a second one
  if it ever loses its volume;
- on shutdown a pod leaves the cluster when the StatefulSet was scaled
  down, and keeps its membership when it is merely restarted;
- members whose pods vanished without leaving are removed;
- readiness and liveness handlers.

```go
node, err := kmsql.Open(ctx,
	kmsql.WithDataDir("/data"),
	kmsql.WithMsqlOptions(
		msql.WithSharedSecret(os.Getenv("MSQL_SECRET")),
		msql.WithMigrations(schema...),
	),
)
if err != nil {
	log.Fatal(err)
}
db := node.DB() // *sql.DB, replicated

// on SIGTERM
err = node.Shutdown(ctx)
```

Then `kubectl scale statefulset myapp --replicas=5` just works, in both
directions.

## Requirements

- The program runs as a StatefulSet with a headless service,
  `podManagementPolicy: Parallel` and a persistent volume per pod.
- The pod's service account may `get` StatefulSets and pods in its
  namespace.
- The readiness probe uses `node.ReadyHandler()`.
- Go 1.27 or later. No cgo; the Kubernetes API is called with the standard
  library, so the only dependencies are those of msql.

A complete set of manifests is in
[examples/todo/k8s/todo.yaml](examples/todo/k8s/todo.yaml).

## Documentation

- [Getting started](wiki/Getting-Started.md)
- [Configuration](wiki/Configuration.md)
- [How it works](wiki/How-It-Works.md)
- [Manifests and RBAC](wiki/Manifests-and-RBAC.md)
- [Limitations](wiki/Limitations.md)

## Testing

`go test -race ./...` runs the unit tests and tests with real msql nodes
against a simulated StatefulSet. `e2e/run.sh` starts a three node Kubernetes
cluster (k0s) in Docker and runs the example through scaling, restarts,
killed pods and volume loss; it needs only Docker.

## Status

Version 0: the API may still change between minor versions.

## License

MIT, see [LICENSE](LICENSE). msql depends on `hashicorp/raft` (MPL-2.0) and
`modernc.org/sqlite` (BSD-3-Clause).
