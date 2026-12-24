// Package kube contains the small part of the Kubernetes API that kmsql
// needs: reading a StatefulSet and checking whether a pod exists.
package kube

import "context"

// StatefulSet holds the fields of a StatefulSet that kmsql uses.
type StatefulSet struct {
	// Replicas is the desired number of pods (spec.replicas).
	Replicas int
	// ServiceName is the governing headless service (spec.serviceName).
	ServiceName string
}

// Pod holds the fields of a pod that kmsql uses.
type Pod struct {
	// Exists is false when there is no pod with the requested name. A pod
	// that is terminating still exists.
	Exists bool
	// Ready reports whether the pod's Ready condition is true, that is,
	// whether its readiness probe passes.
	Ready bool
}

// Client reads cluster state from the Kubernetes API. Implementations must
// be safe for concurrent use.
type Client interface {
	// StatefulSet returns the named StatefulSet.
	StatefulSet(ctx context.Context, namespace, name string) (StatefulSet, error)
	// Pod returns the state of the named pod. A missing pod is not an
	// error: the result then has Exists set to false.
	Pod(ctx context.Context, namespace, name string) (Pod, error)
}
