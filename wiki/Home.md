# kmsql

kmsql runs [msql](https://github.com/tpyle/msql) in a Kubernetes
StatefulSet. msql gives a program a replicated SQL database through
`database/sql`; kmsql makes the replicas follow the StatefulSet: pods find
each other, join when scaled up, leave when scaled down, and survive
restarts.

- [Getting started](Getting-Started.md): from an existing msql program to a
  running StatefulSet.
- [Configuration](Configuration.md): all options and what is detected
  automatically.
- [How it works](How-It-Works.md): cluster creation, the shutdown decision,
  removal of dead members, probes.
- [Manifests and RBAC](Manifests-and-RBAC.md): what the Kubernetes objects
  must contain and why.
- [Limitations](Limitations.md)

For SQL behaviour, transactions, consistency and the limits of statement
based replication see the msql documentation.
