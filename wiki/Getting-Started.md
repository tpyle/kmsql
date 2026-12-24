# Getting started

## 1. Use kmsql in the program

```
go get github.com/tpyle/kmsql
```

Replace `msql.Open` with `kmsql.Open` and `Close` with `Shutdown`:

```go
package main

import (
	"context"
	"log"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/tpyle/kmsql"
	"github.com/tpyle/msql"
)

func main() {
	node, err := kmsql.Open(context.Background(),
		kmsql.WithDataDir("/data"),
		kmsql.WithMsqlOptions(
			msql.WithSharedSecret(os.Getenv("MSQL_SECRET")),
			msql.WithMigrations(msql.Migration{
				Version: 1, Name: "init",
				SQL: "CREATE TABLE notes(id INTEGER PRIMARY KEY, body TEXT)",
			}),
		),
	)
	if err != nil {
		log.Fatal(err)
	}
	db := node.DB() // use like any *sql.DB

	mux := http.NewServeMux()
	mux.Handle("GET /readyz", node.ReadyHandler())
	mux.Handle("GET /livez", node.LiveHandler())
	// ... the program's own handlers, using db ...
	_ = db
	srv := &http.Server{Addr: ":8080", Handler: mux}
	go srv.ListenAndServe()

	sig := make(chan os.Signal, 1)
	signal.Notify(sig, syscall.SIGTERM, os.Interrupt)
	<-sig

	// Stay below terminationGracePeriodSeconds.
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	_ = srv.Shutdown(ctx)
	if err := node.Shutdown(ctx); err != nil {
		log.Fatal(err)
	}
}
```

`kmsql.Node` embeds `*msql.Node`, so `DB`, `Members`, `Leader`,
`WaitForLeader` and the rest are available on it.

`Open` returns when the node is part of the cluster and migrations have
run. Start serving only after it returns.

## 2. Deploy as a StatefulSet

Copy [examples/todo/k8s/todo.yaml](https://github.com/tpyle/kmsql/blob/trunk/examples/todo/k8s/todo.yaml) and
adjust names and the image. The parts that matter are explained in
[Manifests and RBAC](Manifests-and-RBAC.md); in short:

- a headless service with `publishNotReadyAddresses: true`;
- `podManagementPolicy: Parallel`;
- a volume per pod, mounted at the data directory;
- a service account allowed to `get` the StatefulSet and pods;
- a readiness probe on `ReadyHandler`;
- `terminationGracePeriodSeconds` longer than the program's shutdown
  timeout.

## 3. Operate it

| Action | What happens |
|---|---|
| `kubectl scale --replicas=5` | New pods join and receive the data. |
| `kubectl scale --replicas=3` | Pods 3 and 4 leave the cluster, then stop. |
| `kubectl rollout restart` | Pods restart one by one and keep their membership. |
| Pod crash, node drain, eviction | The pod keeps its membership and catches up when it is back. |
| `kubectl scale --replicas=0`, later back up | The cluster stops and resumes with all data. |

Scale down by at most a minority at a time if pods may be killed before
they finish leaving; see [Limitations](Limitations.md).

## Try it locally

`e2e/run.sh --keep` builds the example, starts a three node Kubernetes
cluster in Docker, runs every scenario above and leaves the cluster running
for inspection. It prints the command that removes it.
