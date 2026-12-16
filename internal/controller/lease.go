package controller

import (
	"context"
	"errors"
	"fmt"
	"time"

	corev1 "k8s.io/api/core/v1"

	"github.com/zjp2000/kube-node-maintenance/pkg/lease"
)

const (
	LeaseHolderIdentity = "node-maintenance"
	LeaseDuration       = 5 * time.Minute
	LeaseRenewInterval  = 30 * time.Second
	LeaseRenewTimeout   = 10 * time.Second
	LeaseAcquireTimeout = 10 * time.Second
)

func leaseAlreadyHeld(err error) bool {
	var held lease.AlreadyHeldError
	var heldPtr *lease.AlreadyHeldError
	return errors.As(err, &held) || errors.As(err, &heldPtr)
}

func (r *NodeMaintenanceReconciler) acquireLease(ctx context.Context, node *corev1.Node) error {
	ctx, cancel := context.WithTimeout(ctx, LeaseAcquireTimeout)
	defer cancel()
	return r.LeaseManager.Acquire(ctx, node.DeepCopy())
}

type leaseRenewalError struct{ error }

func (e leaseRenewalError) Unwrap() error { return e.error }

func (r *NodeMaintenanceReconciler) runWithLeaseRenewal(ctx context.Context, node *corev1.Node, execute func(context.Context) error) (err error) {
	workCtx, cancel := context.WithCancel(ctx)
	done := make(chan struct{})
	renewNode := node.DeepCopy()
	var renewErr error
	go func() {
		defer close(done)
		renewErr = r.renewLease(workCtx, renewNode)
		if renewErr != nil {
			cancel()
		}
	}()
	defer func() {
		cancel()
		// Joining the goroutine also synchronizes the read of renewErr.
		<-done
		if renewErr != nil {
			err = leaseRenewalError{fmt.Errorf("lease renewal failed, abort maintenance: %w", renewErr)}
		} else if err == nil && ctx.Err() != nil {
			err = ctx.Err()
		}
	}()
	return execute(workCtx)
}

func (r *NodeMaintenanceReconciler) renewLease(ctx context.Context, node *corev1.Node) error {
	ticker := time.NewTicker(LeaseRenewInterval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return nil
		case <-ticker.C:
			if ctx.Err() != nil {
				return nil
			}
			renewCtx, cancel := context.WithTimeout(ctx, LeaseRenewTimeout)
			err := r.LeaseManager.Acquire(renewCtx, node.DeepCopy())
			if err == nil {
				err = renewCtx.Err()
			}
			cancel()
			if err != nil {
				// An interrupted request is not a renewal failure when work is already stopping.
				if ctx.Err() != nil && errors.Is(err, ctx.Err()) {
					return nil
				}
				return err
			}
		}
	}
}
