package kmsql

import (
	"context"
	"time"
)

// reconcileLoop runs reconcileOnce periodically until ctx is done.
func (n *Node) reconcileLoop(ctx context.Context, interval time.Duration) {
	defer close(n.reconcileDone)
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
		runCtx, cancel := context.WithTimeout(ctx, interval)
		removed, err := n.reconcileOnce(runCtx)
		cancel()
		if err != nil && ctx.Err() == nil {
			n.log.Warn("could not reconcile cluster members with the StatefulSet", "error", err)
		}
		for _, id := range removed {
			n.log.Info("removed a member whose pod is gone", "member", id)
		}
	}
}

// reconcileOnce removes cluster members that were scaled away without
// leaving, for example because their pod was killed. It returns the IDs of
// the members it removed.
//
// It acts only on the leader, so one node does the work. A member is
// removed only if all of the following hold:
//
//   - its ID is a pod name of this StatefulSet,
//   - its ordinal is not below the StatefulSet's replica count,
//   - its pod no longer exists (a terminating pod still exists and gets the
//     chance to leave by itself),
//   - it is not this node.
//
// Members below the replica count are expected back and are never removed.
// Nothing is removed while the StatefulSet is scaled to zero.
func (n *Node) reconcileOnce(ctx context.Context) (removed []string, err error) {
	if !n.m.IsLeader() {
		return nil, nil
	}
	sts, err := n.client.StatefulSet(ctx, n.id.namespace, n.id.statefulSet)
	if err != nil {
		return nil, err
	}
	if sts.Replicas <= 0 {
		return nil, nil
	}
	members, err := n.m.Members()
	if err != nil {
		return nil, err
	}
	for _, member := range members {
		name, ordinal, perr := parsePodName(member.ID)
		if perr != nil || name != n.id.statefulSet || ordinal < sts.Replicas || member.ID == n.id.pod {
			continue
		}
		pod, perr := n.client.Pod(ctx, n.id.namespace, member.ID)
		if perr != nil {
			err = perr
			continue
		}
		if pod.Exists {
			continue
		}
		if rerr := n.m.Remove(ctx, member.ID); rerr != nil {
			err = rerr
			continue
		}
		removed = append(removed, member.ID)
	}
	return removed, err
}
