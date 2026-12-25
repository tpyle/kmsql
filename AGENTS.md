# kmsql

Runs msql (`github.com/tpyle/msql`, a Raft replicated SQLite behind
`database/sql`) in a Kubernetes StatefulSet. Module:
`github.com/tpyle/kmsql`. License: MIT. Pure Go, must build with
`CGO_ENABLED=0`. The only dependency is msql; the Kubernetes API is called
with the standard library on purpose (no client-go).

## Layout

| Path | Purpose |
|---|---|
| `node.go` | `Open` (StatefulSet lookup, guarded bootstrap in `openNode`), `Node`, `Shutdown`/`Close`/`Leave`. The private `member` interface is what kmsql calls on an msql node; tests replace it. |
| `options.go` | All `With...` options and the private `config`. |
| `identity.go` | Pod name parsing, namespace and cluster domain detection (injectable `system`), address derivation. |
| `decide.go` | `decide`: the pure leave-or-close rule. |
| `reconcile.go` | Leader-only removal of members whose pods are gone. |
| `health.go` | `Ready`, `ReadyHandler`, `LiveHandler`. |
| `kube/` | `Client` interface and the stdlib implementation (`New`, `InCluster`). |
| `examples/todo/` | REST service using kmsql, `Dockerfile` (build context is the repository root), `k8s/todo.yaml` with every required object. |
| `e2e/` | `docker-compose.yml` (k0s: 1 controller + 2 workers) and `run.sh`, the end-to-end scenarios. |
| `wiki/` | User documentation. Keep in sync with behaviour changes. Published to the GitHub wiki by `.github/workflows/wiki.yaml`, so link between pages as `Page.md` and to anything outside `wiki/` with a full URL. |
| `.github/` | `workflows/auto.yaml` (tidy, gofmt, vet, CGO-free build, race tests, one iteration of every benchmark, golangci-lint; job name `Test and Lint`), `workflows/wiki.yaml`, `dependabot.yml`, `CODEOWNERS`. |

## Design facts worth knowing

- Options from `WithMsqlOptions` are applied after the derived ones, so
  they override them. The integration tests rely on this to run real msql
  nodes on loopback (`WithBindAddr`, `WithAdvertiseAddr("")`,
  `WithDiscovery`, `WithInMemory`).
- Guarded bootstrap (`openNode`): ordinal 0 first opens msql without
  `WithBootstrap` and with the join timeout set to the bootstrap grace. If
  that fails it bootstraps only when `readyPeer` finds no other ready pod
  of the StatefulSet; otherwise (or when the API cannot be asked) it
  retries the join until `Open`'s context ends. A purely time based guard
  is not enough: on k0s a pod 0 that had lost its volume did not get into
  the cluster within 15s (the leader saw stale or missing DNS records for
  the replaced pod for about 20s) and created a second one. A node with existing
  state returns from the first attempt immediately.
- `config.open` takes a `bootstrap` flag only so tests can tell the two
  kinds of attempt apart; msql options are opaque functions.
- `decide` closes whenever the replica count is unknown. Wrongly staying
  is repairable (reconciler), wrongly leaving is not.
- The reconciler only removes members named `<statefulset>-<n>` with
  `n >= replicas` whose pod object is absent. A terminating pod still
  exists. Do not loosen these rules: members below the replica count are
  expected back.
- `Node.stop` cancels the reconciler and waits for it before closing or
  leaving, and runs once; `Shutdown`, `Close` and `Leave` all go through
  it.
- `kube` re-reads the token file on every request because service account
  tokens rotate. An omitted `spec.replicas` means 1.

- msql versions with different node protocols refuse to connect to each
  other (v0.1.0 and v0.2.0 do). A kmsql release that crosses such a
  boundary cannot be rolled out pod by pod; see `wiki/Limitations.md`.

## Conventions

- Functional `With...` options.
- Semantic versioning (currently v0).
- No emojis; ASCII in logs and code.
- Doc comments describe current behaviour, not history.
- Never run `git commit` / `git merge` / `git rebase`: commits are signed
  with a hardware key by the human. Stage changes and print the command.

## Checks

```
gofmt -l .
go vet ./...
go run honnef.co/go/tools/cmd/staticcheck@latest ./...
go run github.com/golangci/golangci-lint/v2/cmd/golangci-lint@v2.16.0 run ./...
go test -race ./...
CGO_ENABLED=0 go build ./...
e2e/run.sh
```

CI runs golangci-lint with its default linters, which include errcheck:
an ignored error must be explicit (`_ = x.Close()`,
`defer func() { _ = x.Close() }()`). Keep the version in
`.github/workflows/auto.yaml` and the command above the same.

The installed `staticcheck` binary is built with an older Go; use
`go run ...@latest`.

`e2e/run.sh` needs Docker only (kubectl runs inside the k0s controller
container) and takes about ten minutes. Facts found while writing it:

- The `k0sproject/k0s:latest` image tag is ancient (v1.23); the compose
  file pins a current version through `K0S_VERSION`.
- k0s has no default StorageClass; the script installs rancher's
  local-path provisioner.
- Images are loaded with `docker save | k0s ctr -n k8s.io images import -`
  on every node.
- Pods are reached through the API server pod proxy
  (`kubectl get --raw /api/v1/namespaces/default/pods/<pod>:8080/proxy/...`).
- Scenario 7 (pod 0 loses its volume) is the one that caught the time
  based bootstrap guard; keep it. It detects a bootstrap by the log
  message "no existing cluster found"; the guard's retry messages contain
  "not creating one", so do not match on "creating one".
- The "killed pod" scenario freezes the process with `SIGSTOP` so it cannot
  react to `SIGTERM`.
