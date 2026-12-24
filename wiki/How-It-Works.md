# How it works

## Identity and addresses

A StatefulSet gives each pod a fixed name, `<statefulset>-<ordinal>`, and,
through its headless service, a fixed DNS name. kmsql uses the pod name as
the msql node ID and the DNS name as the address the node advertises, so a
pod that restarts with a new IP address is still the same member at the
same address.

Peers are discovered by resolving the headless service, which lists all
pods.

## Creating the cluster

Exactly one node may create a cluster; everyone else joins it. kmsql gives
that role to the pod with ordinal 0, the one pod every StatefulSet has.

Creating a cluster unconditionally on pod 0 would be dangerous. If pod 0
lost its volume while pods 1 and 2 kept running, it would start empty,
create a second cluster and split the data. So pod 0 does this:

1. If it has state on its volume, it resumes it. Nothing else happens.
2. Otherwise it tries to join an existing cluster for the bootstrap grace
   period (`WithBootstrapGrace`, default 15 seconds).
3. If that fails it asks Kubernetes whether any other pod of the
   StatefulSet is ready. A ready pod sees a leader, so a cluster exists:
   pod 0 goes back to step 2, for as long as the context passed to `Open`
   allows. The same happens when Kubernetes cannot be asked.
4. Only when joining failed and no other pod is ready does it create a
   cluster.

Time alone is not a safe signal. The leader reaches pod 0 through its DNS
name, and after the pod has been replaced cluster DNS can keep answering
with the old address, or with none, for tens of seconds. Joining can
therefore take longer than any reasonable grace period.

Step 3 relies on the readiness probe being backed by `ReadyHandler`. With
no readiness probe every running pod counts as ready and pod 0 of a new
deployment would wait forever; the log says which pod it considers proof
of a cluster.

When the StatefulSet has one replica there are no peers and pod 0 creates
the cluster immediately.

Other pods never create a cluster. They retry joining until msql's join
timeout and then exit, to be restarted by Kubernetes.

The cost is that the first start of a new multi-pod deployment takes the
grace period longer.

## Shutdown: leave or close

msql has two ways to stop. `Close` keeps the node a member, which is right
for a restart. `Leave` removes it, which is right when it will not come
back: a member that is gone for good still counts towards the majority, and
enough of them make the cluster unavailable.

Kubernetes sends the same `SIGTERM` in both cases. But when a StatefulSet is
scaled down, `spec.replicas` is lowered first and then the pods with the
highest ordinals are terminated. `Shutdown` reads the StatefulSet and
decides:

| Situation | Action |
|---|---|
| The StatefulSet cannot be read | Close |
| `replicas` is 0, without `WithLeaveOnScaleToZero` | Close |
| ordinal >= `replicas` | Leave |
| otherwise | Close |

When in doubt it closes: a member that wrongly stays is removed later by
the reconciler or by hand, while a member that wrongly leaves has to rejoin
and, in the worst case, cost the cluster its majority.

A scale to zero is treated as stopping the whole application, not as
removing every member. The last members could not leave anyway (a cluster
cannot remove its final node), and keeping the membership lets the cluster
resume unchanged.

## Removing dead members

A pod that is scaled away but cannot leave (it hung, the node died, the
grace period was too short) stays in the member list. Every reconcile
interval the leader removes members for which all of this holds:

- the ID is a pod name of this StatefulSet;
- the ordinal is not below `spec.replicas`;
- the pod object no longer exists;
- it is not the leader itself.

A terminating pod still exists, so it is given the chance to leave by
itself. Members below the replica count are never removed, however long
they are away: Kubernetes will bring them back. Nothing is removed while
the StatefulSet is scaled to zero.

Removal goes through Raft and therefore needs a majority. If more than a
minority of members disappear at once without leaving, the cluster cannot
repair itself; see [Limitations](Limitations.md).

## Probes

`ReadyHandler` answers 200 when the node sees a leader, so a pod that has
lost contact with the majority is taken out of the service.

`LiveHandler` answers 200 as long as the node has not been shut down. It
does not look at the leader on purpose: a node without a majority is
waiting, and restarting it would not help.

## Kubernetes API usage

kmsql makes two kinds of read requests, authenticated as the pod's service
account: `GET` of its StatefulSet (at startup, on shutdown, and on the
leader every reconcile interval) and `GET` of single pods (on the leader
for members above the replica count, and on pod 0 before it creates a
cluster). It does not watch or write anything.
