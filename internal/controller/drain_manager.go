package controller

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"net/http"
	"slices"
	"sync"
	"time"

	corev1 "k8s.io/api/core/v1"
	policyv1 "k8s.io/api/policy/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes"
	"k8s.io/kubectl/pkg/drain"
	"sigs.k8s.io/controller-runtime/pkg/log"
)

const (
	DefaultDrainBatchSize           = 20
	DefaultEvictionConcurrency      = 5
	DefaultEvictionRequestTimeout   = 5 * time.Second
	DefaultDrainRoundTimeout        = 15 * time.Second
	DefaultEvictionRetryDelay       = 5 * time.Second
	DrainBatchRequeueInterval       = time.Second
	DrainErrorRequeueInterval       = 5 * time.Second
	DrainTerminatingRequeueInterval = 10 * time.Second
)

// DrainConfig controls one round, not the lifetime of a maintenance request.
type DrainConfig struct {
	BatchSize              int
	EvictionConcurrency    int
	EvictionRequestTimeout time.Duration
	RoundTimeout           time.Duration
	EvictionRetryDelay     time.Duration
}

func defaultDrainConfig(batchSize int) DrainConfig {
	return DrainConfig{
		BatchSize: batchSize, EvictionConcurrency: DefaultEvictionConcurrency,
		EvictionRequestTimeout: DefaultEvictionRequestTimeout, RoundTimeout: DefaultDrainRoundTimeout,
		EvictionRetryDelay: DefaultEvictionRetryDelay,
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
	HasEligiblePending           bool
	NextRetryAt                  time.Time
	InventoryErr, DispatchErr    error
	AttemptErr, BlockedErr       error
}

func NewDrainManager(client kubernetes.Interface, config DrainConfig) (*DrainManager, error) {
	if config.BatchSize <= 0 || config.EvictionConcurrency <= 0 || config.EvictionRequestTimeout <= 0 ||
		config.RoundTimeout <= 0 || config.EvictionRetryDelay <= 0 {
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

func (m *DrainManager) observePods(ctx context.Context, nodeName string, schedule *drainSchedule, result *DrainResult) {
	list, err := m.ListPodsForDeletion(ctx, nodeName)
	result.InventoryKnown = err == nil
	result.InventoryErr = err
	if err != nil {
		result.Completed = false
		return
	}
	pods := list.Pods()
	slices.SortFunc(pods, func(a, b corev1.Pod) int { return podKeyFor(a).compare(podKeyFor(b)) })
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
	schedule.prune(result.PendingPods)
	result.observeAttempts(schedule, time.Now())
}

func (r *DrainResult) observeAttempts(schedule *drainSchedule, now time.Time) {
	r.BlockedPods, r.BlockedErr, r.AttemptErr = nil, nil, nil
	r.NextRetryAt, r.HasEligiblePending = time.Time{}, false
	for _, pod := range r.PendingPods {
		attempt := schedule.attempts[podKeyFor(pod)]
		switch {
		case !attempt.next.After(now):
			r.HasEligiblePending = true
		case r.NextRetryAt.IsZero() || attempt.next.Before(r.NextRetryAt):
			r.NextRetryAt = attempt.next
		}
		if attempt.blocked {
			r.BlockedPods = append(r.BlockedPods, pod)
			r.BlockedErr = cmp.Or(r.BlockedErr, attempt.err)
		} else {
			r.AttemptErr = cmp.Or(r.AttemptErr, attempt.err)
		}
	}
}

var errMaintenanceInactive = errors.New("maintenance request is no longer active")

// DrainOnce sends at most one bounded batch and never waits for pod deletion.
func (m *DrainManager) DrainOnce(ctx context.Context, nodeName string, schedule *drainSchedule,
	onTargets func(context.Context, DrainResult) error, beforeDispatch func(context.Context) error,
) (DrainResult, error) {
	roundCtx, cancel := context.WithTimeout(ctx, m.config.RoundTimeout)
	defer cancel()
	deadline, _ := roundCtx.Deadline()
	// Stop dispatch early enough to leave time for one final observation.
	dispatchCtx, stopDispatch := context.WithDeadline(roundCtx, deadline.Add(-min(3*time.Second, m.config.RoundTimeout/5)))
	defer stopDispatch()

	result := DrainResult{Started: true}
	m.observePods(dispatchCtx, nodeName, schedule, &result)
	if !result.InventoryKnown || result.Completed {
		result.BudgetExhausted = errors.Is(dispatchCtx.Err(), context.DeadlineExceeded)
		return result, ctx.Err()
	}
	if onTargets != nil {
		if err := onTargets(dispatchCtx, result); err != nil {
			return result, err
		}
	}
	candidates := schedule.selectPods(result.PendingPods, time.Now(), m.config.BatchSize)
	if len(candidates) > 0 && dispatchCtx.Err() == nil {
		if beforeDispatch != nil {
			if err := beforeDispatch(dispatchCtx); err != nil {
				if errors.Is(err, errMaintenanceInactive) {
					return result, err
				}
				if dispatchCtx.Err() == nil {
					result.DispatchErr = fmt.Errorf("verify active maintenance before eviction: %w", err)
					return result, nil
				}
			}
		}
		m.dispatch(dispatchCtx, candidates, schedule, &result)
	}
	result.BudgetExhausted = errors.Is(dispatchCtx.Err(), context.DeadlineExceeded)
	if result.Attempted > 0 {
		if err := ctx.Err(); err != nil {
			result.InventoryKnown, result.InventoryErr = false, err
		} else {
			m.observePods(roundCtx, nodeName, schedule, &result)
		}
		if !result.InventoryKnown {
			result.observeAttempts(schedule, time.Now()) // Retain the last trusted inventory.
		}
		result.BudgetExhausted = result.BudgetExhausted || errors.Is(roundCtx.Err(), context.DeadlineExceeded)
	}
	return result, ctx.Err()
}

func (m *DrainManager) dispatch(ctx context.Context, pods []corev1.Pod, schedule *drainSchedule, result *DrainResult) {
	slots := make(chan struct{}, min(len(pods), m.config.EvictionConcurrency))
	attempts := make([]podAttempt, len(pods))
	var requests sync.WaitGroup
dispatch:
	for i := range pods {
		select {
		case slots <- struct{}{}:
		case <-ctx.Done():
			break dispatch
		}
		if ctx.Err() != nil {
			break
		}
		result.Attempted++
		requests.Go(func() {
			defer func() { <-slots }()
			requestCtx, cancel := context.WithTimeout(ctx, m.config.EvictionRequestTimeout)
			defer cancel()
			attempts[i] = m.evictPod(requestCtx, pods[i])
		})
	}
	requests.Wait()
	for i, attempt := range attempts[:result.Attempted] {
		key := podKeyFor(pods[i])
		schedule.cursor = key
		schedule.attempts[key] = attempt
		if attempt.err == nil {
			result.Accepted++
		}
	}
}

func (m *DrainManager) evictPod(ctx context.Context, pod corev1.Pod) podAttempt {
	var retryAfter time.Time
	ctx = context.WithValue(ctx, evictionRetryAfterKey{}, &retryAfter)
	uid := pod.UID
	err := m.client.PolicyV1().Evictions(pod.Namespace).Evict(ctx, &policyv1.Eviction{
		ObjectMeta:    metav1.ObjectMeta{Namespace: pod.Namespace, Name: pod.Name},
		DeleteOptions: &metav1.DeleteOptions{Preconditions: &metav1.Preconditions{UID: &uid}},
	})
	delay := m.config.EvictionRetryDelay
	if seconds, ok := apierrors.SuggestsClientDelay(err); ok {
		delay = max(delay, time.Duration(seconds)*time.Second)
	}
	attempt := podAttempt{err: err, next: time.Now().Add(delay)}
	if retryAfter.After(attempt.next) {
		attempt.next = retryAfter
	}
	logger := log.FromContext(ctx).V(1).WithValues("node", pod.Spec.NodeName, "pod", pod.Namespace+"/"+pod.Name, "podUID", uid)
	if err == nil {
		logger.Info("Eviction request accepted")
		return attempt
	}
	var status apierrors.APIStatus
	if errors.As(err, &status) {
		code := status.Status().Code
		attempt.blocked = code >= 400 && code < 500 && code != http.StatusNotFound && code != http.StatusRequestTimeout
	}
	if apierrors.IsNotFound(err) {
		attempt.err = fmt.Errorf("policy/v1 Eviction returned NotFound (pod or eviction subresource unavailable): %w", err)
	}
	attempt.err = fmt.Errorf("evict pod %s/%s (%s): %w", pod.Namespace, pod.Name, apierrors.ReasonForError(err), attempt.err)
	logger.Info("Eviction request failed", "error", attempt.err)
	return attempt
}
