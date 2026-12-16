package controller

import (
	"context"
	"errors"
	"fmt"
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
	DefaultEvictionConcurrency    = 5
	DefaultEvictionRequestTimeout = 5 * time.Second
	DefaultDrainRoundTimeout      = 15 * time.Second
)

// DrainConfig controls one round, not the lifetime of a maintenance request.
type DrainConfig struct {
	EvictionConcurrency    int
	EvictionRequestTimeout time.Duration
	RoundTimeout           time.Duration
}

func DefaultDrainConfig() DrainConfig {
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
	PendingPods     []corev1.Pod
	TerminatingPods []corev1.Pod
	BlockedPods     []corev1.Pod
}

func (r DrainResult) Completed() bool {
	return len(r.PendingPods) == 0 && len(r.TerminatingPods) == 0
}

func NewDrainManager(client kubernetes.Interface, config DrainConfig) (*DrainManager, error) {
	if config.EvictionConcurrency <= 0 || config.EvictionRequestTimeout <= 0 || config.RoundTimeout <= 0 {
		return nil, fmt.Errorf("all drain limits and durations must be positive: %+v", config)
	}
	return &DrainManager{client: client, config: config}, nil
}

// Observe returns the filtered inventory as it existed before any evictions.
func (m *DrainManager) Observe(ctx context.Context, nodeName string) (*DrainResult, error) {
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
	if len(errs) != 0 {
		return nil, fmt.Errorf("list pods for eviction: %w", errors.Join(errs...))
	}
	if warnings := list.Warnings(); warnings != "" {
		log.FromContext(ctx).V(1).Info("Drain pod filter warnings", "node", nodeName, "warnings", warnings)
	}
	result := &DrainResult{}
	for _, pod := range list.Pods() {
		if pod.DeletionTimestamp == nil {
			result.PendingPods = append(result.PendingPods, pod)
		} else {
			result.TerminatingPods = append(result.TerminatingPods, pod)
		}
	}
	return result, nil
}

var (
	errDrainRoundTimeout      = errors.New("drain round budget exhausted")
	errEvictionRequestTimeout = errors.New("eviction request timeout")
)

// Evict records 429s without changing the observed inventory or waiting for deletion.
func (m *DrainManager) Evict(ctx context.Context, result *DrainResult) error {
	slots := make(chan struct{}, m.config.EvictionConcurrency)
	var requests sync.WaitGroup
	errs := make([]error, len(result.PendingPods))
dispatch:
	for i, pod := range result.PendingPods {
		select {
		case slots <- struct{}{}:
		case <-ctx.Done():
			break dispatch
		}
		if ctx.Err() != nil {
			<-slots
			break
		}
		requests.Go(func() {
			defer func() { <-slots }()
			if ctx.Err() != nil {
				return
			}
			requestCtx, cancel := context.WithTimeoutCause(ctx, m.config.EvictionRequestTimeout, errEvictionRequestTimeout)
			defer cancel()
			err := m.evictPod(requestCtx, pod)
			if err == nil {
				return
			}
			// A request's own timeout is an error, even if the round budget has now run out.
			if ctx.Err() != nil && errors.Is(err, ctx.Err()) && context.Cause(requestCtx) != errEvictionRequestTimeout {
				return
			}
			errs[i] = err
		})
	}
	requests.Wait()
	for i, err := range errs {
		if apierrors.IsTooManyRequests(err) {
			result.BlockedPods = append(result.BlockedPods, result.PendingPods[i])
			errs[i] = nil
		}
	}
	if ctx.Err() != nil && context.Cause(ctx) != errDrainRoundTimeout {
		errs = append(errs, ctx.Err())
	}
	return errors.Join(errs...)
}

func (m *DrainManager) evictPod(ctx context.Context, pod corev1.Pod) error {
	uid := pod.UID
	err := m.client.PolicyV1().Evictions(pod.Namespace).Evict(ctx, &policyv1.Eviction{
		ObjectMeta:    metav1.ObjectMeta{Namespace: pod.Namespace, Name: pod.Name},
		DeleteOptions: &metav1.DeleteOptions{Preconditions: &metav1.Preconditions{UID: &uid}},
	})
	logger := log.FromContext(ctx).V(1).WithValues("node", pod.Spec.NodeName, "pod", pod.Namespace+"/"+pod.Name, "podUID", uid)
	if err == nil {
		logger.Info("Eviction request accepted")
		return nil
	}
	if apierrors.IsNotFound(err) {
		err = fmt.Errorf("policy/v1 Eviction returned NotFound (pod or eviction subresource unavailable): %w", err)
	}
	err = fmt.Errorf("evict pod %s/%s: %w", pod.Namespace, pod.Name, err)
	logger.Info("Eviction request failed", "error", err)
	return err
}
