package kmsql

// action is what a node does with its cluster membership when it shuts
// down.
type action int

const (
	// actionClose keeps the membership: the pod is expected back.
	actionClose action = iota
	// actionLeave gives the membership up: the pod is being scaled away.
	actionLeave
)

// String returns the name of the action.
func (a action) String() string {
	if a == actionLeave {
		return "leave"
	}
	return "close"
}

// decide chooses the shutdown action for the pod with the given ordinal.
//
// Kubernetes lowers the StatefulSet's replica count before it deletes the
// pods with the highest ordinals, so a terminating pod whose ordinal is not
// below the replica count is being scaled away. Any other termination
// (rolling update, eviction, node drain) is followed by a restart.
//
// known is false when the replica count could not be read; the pod then
// keeps its membership, because a member that wrongly stays can be removed
// later while one that wrongly leaves has to rejoin. A scale to zero keeps
// the membership too unless leaveOnZero is set.
func decide(ordinal, replicas int, known, leaveOnZero bool) action {
	switch {
	case !known:
		return actionClose
	case replicas <= 0:
		if leaveOnZero {
			return actionLeave
		}
		return actionClose
	case ordinal >= replicas:
		return actionLeave
	default:
		return actionClose
	}
}
