// Modified for the local namespace and controller API.

package lease

import (
	"context"
	"fmt"
	"os"
	"time"

	"github.com/go-logr/logr"

	coordv1 "k8s.io/api/coordination/v1"
	v1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	apitypes "k8s.io/apimachinery/pkg/types"
	"k8s.io/utils/ptr"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

const (
	// NSEnvVar overrides the default namespace for node maintenance leases.
	NSEnvVar       = "LEASE_NAMESPACE"
	defaultLeaseNs = "node-coordination"
)

type Manager interface {
	// Acquire creates or renews a node's lease, or returns AlreadyHeldError if someone else holds it.
	Acquire(ctx context.Context, node *v1.Node) error
	// Release deletes the node's lease only if it is still owned by this holder.
	Release(ctx context.Context, nodeName string) error
}

type manager struct {
	client.Client
	holderIdentity string
	namespace      string
	leaseDuration  time.Duration
	log            logr.Logger
}

// AlreadyHeldError is returned when the lease is held by a different holder.
type AlreadyHeldError struct {
	holderIdentity string
}

func (e AlreadyHeldError) Error() string {
	return fmt.Sprintf("can't update the lease because it is held by different owner: %s", e.holderIdentity)
}

func setupLeaseNs(cl client.Client, log logr.Logger, leaseNsName string) error {
	ns := &v1.Namespace{}
	key := apitypes.NamespacedName{Name: leaseNsName}
	if err := cl.Get(context.Background(), key, ns); err != nil {
		if !apierrors.IsNotFound(err) {
			log.Error(err, "couldn't get lease namespace", "namespace", leaseNsName)
			return fmt.Errorf("couldn't get lease namespace: %w", err)
		}
		if err := createLeaseNs(cl, leaseNsName); err != nil {
			log.Error(err, "couldn't create lease namespace", "namespace", leaseNsName)
			return fmt.Errorf("couldn't create lease namespace: %w", err)
		}
	}
	return nil
}

func getLeaseNsName() string {
	if override := os.Getenv(NSEnvVar); override != "" {
		return override
	}
	return defaultLeaseNs
}

func createLeaseNs(cl client.Client, leaseNsName string) error {
	ns := &v1.Namespace{
		ObjectMeta: metav1.ObjectMeta{
			Name: leaseNsName,
		},
	}
	err := cl.Create(context.Background(), ns)
	if apierrors.IsAlreadyExists(err) {
		return nil
	}
	return err
}

// NewManager initializes the namespace and creates a lease manager for the holder.
func NewManager(cl client.Client, holderIdentity string, leaseDuration time.Duration) (Manager, error) {
	log := ctrl.Log.WithName("leaseManager")
	leaseNsName := getLeaseNsName()
	if err := setupLeaseNs(cl, log, leaseNsName); err != nil {
		return nil, err
	}
	return &manager{
		Client:         cl,
		holderIdentity: holderIdentity,
		namespace:      leaseNsName,
		leaseDuration:  leaseDuration,
		log:            log,
	}, nil
}

func (l *manager) createLease(ctx context.Context, node *v1.Node) error {
	microTimeNow := metav1.NowMicro()

	lease := &coordv1.Lease{
		ObjectMeta: metav1.ObjectMeta{
			Name:            "node-" + node.Name,
			Namespace:       l.namespace,
			OwnerReferences: []metav1.OwnerReference{nodeOwner(node)},
		},
		Spec: coordv1.LeaseSpec{
			HolderIdentity:       &l.holderIdentity,
			LeaseDurationSeconds: ptr.To(int32(l.leaseDuration.Seconds())),
			AcquireTime:          &microTimeNow,
			RenewTime:            &microTimeNow,
			LeaseTransitions:     ptr.To(int32(0)),
		},
	}

	if err := l.Client.Create(ctx, lease); err != nil {
		l.log.Error(err, "failed to create lease")
		return err
	}
	return nil
}

func (l *manager) Acquire(ctx context.Context, node *v1.Node) error {
	lease, err := l.getLease(ctx, node.Name)

	if err != nil {
		if apierrors.IsNotFound(err) {
			return l.createLease(ctx, node)
		}
		return err
	}

	needUpdateLease := false
	setAcquireAndLeaseTransitions := false
	currentTime := metav1.NowMicro()
	if lease.Spec.HolderIdentity != nil && *lease.Spec.HolderIdentity == l.holderIdentity {
		needUpdateLease, setAcquireAndLeaseTransitions = needUpdateOwnedLease(lease, currentTime, l.leaseDuration)
		if needUpdateLease {
			l.log.V(1).Info("Renewing owned lease", "holder", l.holderIdentity, "setAcquireTime", setAcquireAndLeaseTransitions)
		}
	} else {
		// can't take over the lease if it is currently valid.
		if isValidLease(lease, currentTime.Time) {
			identity := "unknown"
			if lease.Spec.HolderIdentity != nil {
				identity = *lease.Spec.HolderIdentity
			}
			return AlreadyHeldError{holderIdentity: identity}
		}
		needUpdateLease = true

		l.log.V(1).Info("Taking over foreign lease")
		setAcquireAndLeaseTransitions = true
	}

	if needUpdateLease {
		if setAcquireAndLeaseTransitions {
			lease.Spec.AcquireTime = &currentTime
			if lease.Spec.LeaseTransitions != nil {
				*lease.Spec.LeaseTransitions += int32(1)
			} else {
				lease.Spec.LeaseTransitions = ptr.To(int32(1))
			}
		}
		lease.ObjectMeta.OwnerReferences = []metav1.OwnerReference{nodeOwner(node)}
		lease.Spec.HolderIdentity = &l.holderIdentity
		lease.Spec.LeaseDurationSeconds = ptr.To(int32(l.leaseDuration.Seconds()))
		lease.Spec.RenewTime = &currentTime
		if err := l.Client.Update(ctx, lease); err != nil {
			l.log.Error(err, "Failed to update lease", "node", node.Name)
			return err
		}
	}

	return nil
}

func nodeOwner(node *v1.Node) metav1.OwnerReference {
	return metav1.OwnerReference{APIVersion: "v1", Kind: "Node", Name: node.Name, UID: node.UID}
}

func leaseDueTime(lease *coordv1.Lease) time.Time {
	return lease.Spec.RenewTime.Time.Add(time.Duration(*lease.Spec.LeaseDurationSeconds) * time.Second)
}

func needUpdateOwnedLease(lease *coordv1.Lease, currentTime metav1.MicroTime, requestedLeaseDuration time.Duration) (bool, bool) {

	if lease.Spec.RenewTime == nil || lease.Spec.LeaseDurationSeconds == nil {
		return true, true
	}
	dueTime := leaseDueTime(lease)

	// if lease expired right now, then both update the lease and the acquire time (second rvalue)
	// if the acquire time has been previously nil
	if dueTime.Before(currentTime.Time) {
		return true, lease.Spec.AcquireTime == nil
	}

	deadline := currentTime.Add(requestedLeaseDuration)

	// Renew without changing the acquire time, including when the configured duration changes.
	return *lease.Spec.LeaseDurationSeconds != int32(requestedLeaseDuration.Seconds()) || dueTime.Before(deadline), false
}

func isValidLease(lease *coordv1.Lease, currentTime time.Time) bool {

	if lease.Spec.RenewTime == nil || lease.Spec.LeaseDurationSeconds == nil {
		return false
	}

	renewTime := (*lease.Spec.RenewTime).Time
	dueTime := leaseDueTime(lease)

	// valid lease if: due time not in the past and renew time not in the future
	return !dueTime.Before(currentTime) && !renewTime.After(currentTime)
}

func (l *manager) getLease(ctx context.Context, nodeName string) (*coordv1.Lease, error) {
	lease := &coordv1.Lease{}
	if err := l.Get(ctx, client.ObjectKey{Namespace: l.namespace, Name: "node-" + nodeName}, lease); err != nil {
		return nil, err
	}
	return lease, nil
}

func (l *manager) Release(ctx context.Context, nodeName string) error {
	current, err := l.getLease(ctx, nodeName)
	if err != nil {
		return client.IgnoreNotFound(err)
	}
	if current.Spec.HolderIdentity == nil || *current.Spec.HolderIdentity != l.holderIdentity {
		return nil
	}
	// Don't delete a Lease that was taken over after we read it.
	return client.IgnoreNotFound(l.Delete(ctx, current, client.Preconditions{
		UID: &current.UID, ResourceVersion: &current.ResourceVersion,
	}))
}
