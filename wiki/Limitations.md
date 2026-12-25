# Limitations

- **StatefulSets only.** Identity and the shutdown decision rely on the
  `<name>-<ordinal>` pod names and on `spec.replicas`. Deployments,
  DaemonSets and bare pods are not supported.

- **`spec.ordinals.start` is not supported.** Ordinals are assumed to start
  at 0: pod 0 creates the cluster and a pod is scaled away when its ordinal
  is at least `spec.replicas`.

- **Scale down gracefully, or by a minority at a time.** Each pod leaves
  on its own, and with `Parallel` pod management all scaled away pods stop
  at once. That is fine when they get to run `Shutdown`. If a majority of
  the members is killed without leaving, the remainder has no majority and
  cannot remove them; the reconciler cannot help because removal itself
  needs a majority. Recover by scaling back up.

- **Never go from many replicas straight to one or two under pressure.**
  The same reasoning: 5 to 1 requires four pods to leave cleanly.

- **Losing the volumes of a majority loses the cluster.** A single pod that
  loses its volume rejoins and copies the data. If pod 0 loses its volume
  while no other pod is ready (the rest of the cluster is down or has no
  majority) it creates a new, empty cluster after the bootstrap grace
  period. Restore the other pods before restarting pod 0 in that
  situation.

- **A new cluster needs the Kubernetes API and a readiness probe.** Pod 0
  creates a cluster only after confirming that no other pod is ready. If
  it cannot read the StatefulSet and pods, or if pods report ready without
  seeing a leader, it keeps waiting.

- **Scale to zero keeps the member list.** Scaling to 0 and then up to
  fewer replicas than before leaves members that never return. They are
  removed by the reconciler once a majority of the old members runs; if the
  new replica count is below that majority, the cluster has no leader.
  Scale down first, then to zero.

- **An even number of replicas adds no fault tolerance.** Use 3 or 5.

- **Shutdown depends on the API server.** If the StatefulSet cannot be read
  within 5 seconds the pod keeps its membership; the reconciler removes it
  afterwards if it really was scaled away.

- **Some upgrades cannot be rolling updates.** Pods running msql versions
  with different node protocols refuse to connect to each other, so during
  a rolling update the new pods could not join the old ones. For such an
  upgrade scale the StatefulSet to 0, change the image, and scale back up;
  the cluster resumes with its data. kmsql v0.1.0 uses msql v0.1.0 and
  later versions use msql v0.2.0, whose protocol differs.

- **One msql cluster per StatefulSet.** Two StatefulSets cannot share a
  cluster.

The limits of msql itself (deterministic writes, single writer, database
size) are described in its documentation.
