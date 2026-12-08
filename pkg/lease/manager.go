// Adapted from github.com/medik8s/common/pkg/lease v1.17.0 (Apache-2.0; see LICENSE).
// Modified for the local namespace and controller API.

package lease

import (
	"context"
	"fmt"
	"os"
	"strings"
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
	// RequestLease creates or renews a lease, or returns AlreadyHeldError if someone else holds it.
	RequestLease(ctx context.Context, obj client.Object, leaseDuration time.Duration) error
	// GetLease fetches the lease for the object.
	GetLease(ctx context.Context, obj client.Object) (*coordv1.Lease, error)
}

type manager struct {
	client.Client
	holderIdentity string
	namespace      string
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
	return cl.Create(context.Background(), ns)
}

// NewManager initializes the namespace and creates a lease manager for the holder.
func NewManager(cl client.Client, holderIdentity string) (Manager, error) {
	log := ctrl.Log.WithName("leaseManager")
	leaseNsName := getLeaseNsName()
	if err := setupLeaseNs(cl, log, leaseNsName); err != nil {
		return nil, err
	}
	return &manager{
		Client:         cl,
		holderIdentity: holderIdentity,
		namespace:      leaseNsName,
		log:            log,
	}, nil
}

func (l *manager) createLease(ctx context.Context, obj client.Object, duration time.Duration) error {
	kind, _, err := getObjKindVersion(obj)
	if err != nil {
		l.log.Error(err, "couldn't fetch obj kind")
		return err
	}
	//no need to check for error, already checked
	owner, _ := makeExpectedOwnerOfLease(obj)
	microTimeNow := metav1.NowMicro()

	lease := &coordv1.Lease{
		ObjectMeta: metav1.ObjectMeta{
			Name:            generateLeaseName(kind, obj.GetName()),
			Namespace:       l.namespace,
			OwnerReferences: []metav1.OwnerReference{*owner},
		},
		Spec: coordv1.LeaseSpec{
			HolderIdentity:       &l.holderIdentity,
			LeaseDurationSeconds: ptr.To(int32(duration.Seconds())),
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

func (l *manager) RequestLease(ctx context.Context, obj client.Object, leaseDuration time.Duration) error {
	lease, err := l.GetLease(ctx, obj)

	if err != nil {
		if apierrors.IsNotFound(err) {
			return l.createLease(ctx, obj, leaseDuration)
		}
		return err
	}

	needUpdateLease := false
	setAcquireAndLeaseTransitions := false
	currentTime := metav1.NowMicro()
	if lease.Spec.HolderIdentity != nil && *lease.Spec.HolderIdentity == l.holderIdentity {
		needUpdateLease, setAcquireAndLeaseTransitions = needUpdateOwnedLease(lease, currentTime, leaseDuration)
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
		//no need to check for error, was already checked at the top getLease statement
		owner, _ := makeExpectedOwnerOfLease(obj)
		lease.ObjectMeta.OwnerReferences = []metav1.OwnerReference{*owner}
		lease.Spec.HolderIdentity = &l.holderIdentity
		lease.Spec.LeaseDurationSeconds = ptr.To(int32(leaseDuration.Seconds()))
		lease.Spec.RenewTime = &currentTime
		if err := l.Client.Update(ctx, lease); err != nil {
			l.log.Error(err, "Failed to update lease", "object", obj.GetName())
			return err
		}
	}

	return nil
}

func makeExpectedOwnerOfLease(obj client.Object) (*metav1.OwnerReference, error) {
	kind, version, err := getObjKindVersion(obj)
	if err != nil {
		return nil, err
	}
	return &metav1.OwnerReference{
		APIVersion: version,
		Kind:       kind,
		Name:       obj.GetName(),
		UID:        obj.GetUID(),
	}, nil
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

	// about to expire, update the lease but not the acquired time (second value)
	return dueTime.Before(deadline), false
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

func (l *manager) GetLease(ctx context.Context, obj client.Object) (*coordv1.Lease, error) {
	kind, _, err := getObjKindVersion(obj)
	if err != nil {
		l.log.Error(err, "couldn't fetch obj kind")
		return nil, err
	}
	nName := apitypes.NamespacedName{Namespace: l.namespace, Name: generateLeaseName(kind, obj.GetName())}
	lease := &coordv1.Lease{}

	if err := l.Client.Get(ctx, nName, lease); err != nil {
		if !apierrors.IsNotFound(err) {
			l.log.Error(err, "couldn't fetch lease")
		}
		return nil, err
	}

	return lease, nil
}

func generateLeaseName(kind string, name string) string {
	return strings.ToLower(fmt.Sprintf("%s-%s", kind, name))
}

func getObjKindVersion(obj client.Object) (string, string, error) {
	kind := obj.GetObjectKind().GroupVersionKind().Kind
	version := obj.GetObjectKind().GroupVersionKind().Version

	if len(kind) == 0 || len(version) == 0 {
		if _, ok := obj.(*v1.Node); ok {
			kind = v1.SchemeGroupVersion.WithKind("Node").Kind
			version = v1.SchemeGroupVersion.WithKind("Node").Version
		} else if _, ok := obj.(*v1.Pod); ok {
			kind = v1.SchemeGroupVersion.WithKind("Pod").Kind
			version = v1.SchemeGroupVersion.WithKind("Pod").Version
		} else {
			return "", "", fmt.Errorf("couldn't find kind or version for obj %s", obj.GetName())
		}
	}
	return kind, version, nil
}
