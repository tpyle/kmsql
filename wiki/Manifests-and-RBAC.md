# Manifests and RBAC

[examples/todo/k8s/todo.yaml](https://github.com/tpyle/kmsql/blob/trunk/examples/todo/k8s/todo.yaml) is a complete,
tested set of objects. This page explains the parts kmsql depends on.

## StatefulSet

| Setting | Why |
|---|---|
| `serviceName: <headless service>` | Gives pods their stable DNS names; kmsql reads the name from here. |
| `podManagementPolicy: Parallel` | Required. With the default, Kubernetes starts pod 1 only when pod 0 is ready. After a full stop pod 0 alone has no majority, never becomes ready, and the cluster never comes back. |
| `volumeClaimTemplates` | The Raft log must survive restarts. A pod that loses its volume has to copy all data again. |
| `terminationGracePeriodSeconds` | Must be longer than the program's shutdown timeout. Leaving takes up to msql's apply timeout (10s by default) plus the time to drain requests. |
| `serviceAccountName` | An account with the role below. |
| `/tmp` writable | SQLite writes temporary files for large queries; mount an `emptyDir` if the root file system is read-only. |

Leave `persistentVolumeClaimRetentionPolicy` at its default (`Retain`). A
pod that is scaled away has left the cluster, so its old volume is
harmless: when the pod returns, msql notices it is no longer a member and
joins again.

## Headless service

```yaml
spec:
  clusterIP: None
  publishNotReadyAddresses: true
```

`publishNotReadyAddresses` is required: pods must find each other before
they can become ready.

## RBAC

```yaml
rules:
  - apiGroups: ["apps"]
    resources: ["statefulsets"]
    resourceNames: ["<statefulset>"]
    verbs: ["get"]
  - apiGroups: [""]
    resources: ["pods"]
    verbs: ["get"]
```

If the role is missing, `Open` fails (unless `WithHeadlessService` is set),
`Shutdown` always closes and the reconciler logs a warning every interval.

The service account token must be mounted, which is the default
(`automountServiceAccountToken`).

## Probes

```yaml
readinessProbe:
  httpGet: {path: /readyz, port: http}
livenessProbe:
  httpGet: {path: /livez, port: http}
startupProbe:
  httpGet: {path: /livez, port: http}
  periodSeconds: 2
  failureThreshold: 60
```

The readiness probe is required, not optional: pod 0 uses the readiness of
the other pods to decide whether a cluster already exists (see
[How it works](How-It-Works.md)). A pod must be ready only when it sees a
leader, which is what `ReadyHandler` reports.

The handlers exist only after `Open` returns, and `Open` can take the
bootstrap grace period or, when a pod waits for others, much longer. The
startup probe keeps the liveness probe from killing the pod meanwhile.

## PodDisruptionBudget

`maxUnavailable: 1` keeps node drains from stopping a majority of the pods
at the same time.

## Secrets

Pass msql's shared secret from a `Secret`. All pods must use the same
value. For encryption between pods add `msql.WithTLSConfig` through
`WithMsqlOptions`.

## Network policy

Pods need to reach each other on the cluster port (7000 by default) and the
Kubernetes API server.
