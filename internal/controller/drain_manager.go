package controller

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"net/http"
	"sync"
	"time"

	corev1 "k8s.io/api/core/v1"
	policyv1 "k8s.io/api/policy/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/kubernetes"
	"k8s.io/kubectl/pkg/drain"
	"sigs.k8s.io/controller-runtime/pkg/log"
)

const (
	DefaultEvictionConcurrency    = 5
	DefaultEvictionRequestTimeout = 5 * time.Second
	DefaultDrainRoundTimeout      = 15 * time.Second

	DrainPendingRequeueInterval     = 5 * time.Second
	DrainErrorRequeueInterval       = 5 * time.Second
	DrainTerminatingRequeueInterval = 10 * time.Second
)

// DrainConfig controls one round, not the lifetime of a maintenance request.
type DrainConfig struct {
	EvictionConcurrency    int
	EvictionRequestTimeout time.Duration
	RoundTimeout           time.Duration
}

func defaultDrainConfig() DrainConfig {
	return DrainConfig{
		EvictionConcurrency:    DefaultEvictionConcurrency,
		EvictionRequestTimeout: DefaultEvictionRequestTimeout,
		RoundTimeout:           DefaultDrainRoundTimeout,
	}
}

type DrainManager struct {
	client kubernetes.Interface
	config DrainConfig
}

type DrainResult struct {
	PendingPods, TerminatingPods, BlockedPods []corev1.Pod
	Started                                   bool
	// HasInventory can still be true after a failed final observation (InventoryKnown=false).
	HasInventory, InventoryKnown bool
	Completed, BudgetExhausted   bool
	Attempted, Accepted          int
	InventoryErr, DispatchErr    error
	AttemptErr, BlockedErr       error
}

func NewDrainManager(client kubernetes.Interface, config DrainConfig) (*DrainManager, error) {
	if config.EvictionConcurrency <= 0 || config.EvictionRequestTimeout <= 0 || config.RoundTimeout <= 0 {
		return nil, fmt.Errorf("all drain limits and durations must be positive: %+v", config)
	}
	return &DrainManager{client: client, config: config}, nil
}

func (m *DrainManager) ListPodsForDeletion(ctx context.Context, nodeName string) (*drain.PodDeleteList, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	helper := drain.Helper{
		Ctx: ctx, Client: m.client,
		Force: true, DeleteEmptyDirData: true, IgnoreAllDaemonSets: true,
		SkipWaitForDeleteTimeoutSeconds: 0,
	}
	list, errs := helper.GetPodsForDeletion(nodeName)
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if list != nil {
		if warnings := list.Warnings(); warnings != "" {
			log.FromContext(ctx).V(1).Info("Drain pod filter warnings", "node", nodeName, "warnings", warnings)
		}
	}
	if len(errs) != 0 {
		return list, fmt.Errorf("list pods for eviction: %w", errors.Join(errs...))
	}
	return list, nil
}

func (m *DrainManager) observePods(ctx context.Context, nodeName string, result *DrainResult) {
	list, err := m.ListPodsForDeletion(ctx, nodeName)
	result.InventoryKnown = err == nil
	result.InventoryErr = err
	if err != nil {
		result.Completed = false
		return
	}
	pods := list.Pods()
	result.HasInventory = true
	result.Completed = len(pods) == 0
	result.PendingPods, result.TerminatingPods = nil, nil
	for _, pod := range pods {
		if pod.DeletionTimestamp == nil {
			result.PendingPods = append(result.PendingPods, pod)
		} else {
			result.TerminatingPods = append(result.TerminatingPods, pod)
		}
	}
}

var errMaintenanceInactive = errors.New("maintenance request is no longer active")

// DrainOnce submits evictions with bounded concurrency and never waits for pod deletion.
func (m *DrainManager) DrainOnce(ctx context.Context, nodeName string,
	onTargets func(context.Context, DrainResult) error, beforeDispatch func(context.Context) error,
) (DrainResult, error) {
	roundCtx, cancel := context.WithTimeout(ctx, m.config.RoundTimeout)
	defer cancel()
	deadline, _ := roundCtx.Deadline()
	// Stop dispatch early enough to leave time for one final observation.
	dispatchCtx, stopDispatch := context.WithDeadline(roundCtx, deadline.Add(-min(3*time.Second, m.config.RoundTimeout/5)))
	defer stopDispatch()

	result := DrainResult{Started: true}
	m.observePods(dispatchCtx, nodeName, &result)
	if !result.InventoryKnown || result.Completed {
		result.BudgetExhausted = errors.Is(dispatchCtx.Err(), context.DeadlineExceeded)
		return result, ctx.Err()
	}
	if onTargets != nil {
		if err := onTargets(dispatchCtx, result); err != nil {
			return result, err
		}
	}
	var attempts []evictionResult
	if len(result.PendingPods) > 0 && dispatchCtx.Err() == nil {
		if beforeDispatch != nil {
			if err := beforeDispatch(dispatchCtx); err != nil {
				if ctx.Err() != nil {
					return result, ctx.Err()
				}
				if errors.Is(err, errMaintenanceInactive) {
					return result, err
				}
				result.DispatchErr = fmt.Errorf("verify active maintenance before eviction: %w", err)
			}
		}
		if result.DispatchErr == nil {
			attempts = m.dispatch(dispatchCtx, result.PendingPods)
		}
	}
	result.BudgetExhausted = errors.Is(dispatchCtx.Err(), context.DeadlineExceeded)
	if len(attempts) > 0 {
		m.observePods(roundCtx, nodeName, &result)
		result.summarizeAttempts(attempts)
		result.BudgetExhausted = result.BudgetExhausted || errors.Is(roundCtx.Err(), context.DeadlineExceeded)
	}
	return result, ctx.Err()
}

type evictionResult struct {
	Pod     corev1.Pod
	Err     error
	Blocked bool
}

func (r *DrainResult) summarizeAttempts(attempts []evictionResult) {
	// If the refresh failed, PendingPods still holds the last trusted inventory.
	pending := make(map[types.UID]struct{}, len(r.PendingPods))
	for _, pod := range r.PendingPods {
		pending[pod.UID] = struct{}{}
	}
	r.Attempted = len(attempts)
	for _, attempt := range attempts {
		if attempt.Err == nil {
			r.Accepted++
			continue
		}
		if _, stillPending := pending[attempt.Pod.UID]; !stillPending {
			continue
		}
		if attempt.Blocked {
			r.BlockedPods = append(r.BlockedPods, attempt.Pod)
			r.BlockedErr = cmp.Or(r.BlockedErr, attempt.Err)
		} else {
			r.AttemptErr = cmp.Or(r.AttemptErr, attempt.Err)
		}
	}
}

func (m *DrainManager) dispatch(ctx context.Context, pods []corev1.Pod) []evictionResult {
	slots := make(chan struct{}, min(len(pods), m.config.EvictionConcurrency))
	attempts := make([]evictionResult, len(pods))
	var requests sync.WaitGroup
	attempted := 0
dispatch:
	for i := range pods {
		select {
		case slots <- struct{}{}:
		case <-ctx.Done():
			break dispatch
		}
		if ctx.Err() != nil {
			<-slots
			break
		}
		attempted++
		requests.Go(func() {
			defer func() { <-slots }()
			requestCtx, cancel := context.WithTimeout(ctx, m.config.EvictionRequestTimeout)
			defer cancel()
			attempts[i] = m.evictPod(requestCtx, pods[i])
		})
	}
	requests.Wait()
	return attempts[:attempted]
}

func (m *DrainManager) evictPod(ctx context.Context, pod corev1.Pod) evictionResult {
	uid := pod.UID
	err := m.client.PolicyV1().Evictions(pod.Namespace).Evict(ctx, &policyv1.Eviction{
		ObjectMeta:    metav1.ObjectMeta{Namespace: pod.Namespace, Name: pod.Name},
		DeleteOptions: &metav1.DeleteOptions{Preconditions: &metav1.Preconditions{UID: &uid}},
	})
	result := evictionResult{Pod: pod}
	logger := log.FromContext(ctx).V(1).WithValues("node", pod.Spec.NodeName, "pod", pod.Namespace+"/"+pod.Name, "podUID", uid)
	if err == nil {
		logger.Info("Eviction request accepted")
		return result
	}
	var status apierrors.APIStatus
	if errors.As(err, &status) {
		code := status.Status().Code
		result.Blocked = code >= 400 && code < 500 && code != http.StatusNotFound && code != http.StatusRequestTimeout
	}
	if apierrors.IsNotFound(err) {
		err = fmt.Errorf("policy/v1 Eviction returned NotFound (pod or eviction subresource unavailable): %w", err)
	}
	result.Err = fmt.Errorf("evict pod %s/%s (%s): %w", pod.Namespace, pod.Name, apierrors.ReasonForError(err), err)
	logger.Info("Eviction request failed", "error", result.Err)
	return result
}
