package kmsql

import "net/http"

// Ready reports whether the node can serve requests: it is running and
// sees a cluster leader.
func (n *Node) Ready() bool {
	if n.stopped.Load() {
		return false
	}
	_, addr := n.m.Leader()
	return addr != ""
}

// ReadyHandler returns a handler for a readiness probe. It answers 200
// when Ready is true and 503 otherwise.
//
// The StatefulSet must use podManagementPolicy "Parallel" with this probe:
// a pod that starts alone after a full stop has no leader, and with ordered
// pod management Kubernetes would wait for it forever instead of starting
// the pods that complete the majority.
func (n *Node) ReadyHandler() http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		if !n.Ready() {
			http.Error(w, "no leader", http.StatusServiceUnavailable)
			return
		}
		_, _ = w.Write([]byte("ok\n"))
	})
}

// LiveHandler returns a handler for a liveness probe. It answers 200 until
// the node has been shut down. It deliberately does not depend on the
// leader: a node without a majority is waiting, not broken, and restarting
// it would not help.
func (n *Node) LiveHandler() http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		if n.stopped.Load() {
			http.Error(w, "shut down", http.StatusServiceUnavailable)
			return
		}
		_, _ = w.Write([]byte("ok\n"))
	})
}
