package controller

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"slices"
	"time"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/client-go/kubernetes"
	"k8s.io/klog"
	"k8s.io/kubectl/pkg/cmd/util"
	"k8s.io/kubectl/pkg/drain"
)

const (
	DefaultDrainBatchSize     = 20
	DefaultDrainBatchTimeout  = 5 * time.Minute
	DefaultEvictionRetryDelay = 2 * time.Second
	DrainBatchRequeueInterval = time.Second
	DrainErrorRequeueInterval = 5 * time.Second
)

// DrainConfig controls one batch, not the lifetime of a maintenance request.
type DrainConfig struct {
	BatchSize          int
	BatchTimeout       time.Duration
	EvictionRetryDelay time.Duration
}

type DrainManager struct {
	client         kubernetes.Interface
	config         DrainConfig
	helperTemplate drain.Helper
}

// DrainResult reports the latest confirmed inventory and the size of the attempted batch.
type DrainResult struct {
	PendingPods  []corev1.Pod
	PendingKnown bool
	Completed    bool
	Processed    int
}

func NewDrainManager(client kubernetes.Interface, config DrainConfig) (*DrainManager, error) {
	if config.BatchSize <= 0 || config.BatchTimeout <= 0 || config.EvictionRetryDelay <= 0 {
		return nil, fmt.Errorf("drain batch size, batch timeout and eviction retry delay must all be positive: %+v", config)
	}
	return &DrainManager{
		client: client,
		config: config,
		helperTemplate: drain.Helper{
			Force:                true,
			DeleteEmptyDirData:   true,
			IgnoreAllDaemonSets:  true,
			GracePeriodSeconds:   -1,
			DryRunStrategy:       util.DryRunNone,
			EvictErrorRetryDelay: config.EvictionRetryDelay,
			Out:                  writer{klog.Info},
			ErrOut:               writer{klog.Error},
			OnPodDeletedOrEvicted: func(pod *corev1.Pod, _ bool) {
				klog.Infof("pod: %s/%s evicted from node: %s", pod.Namespace, pod.Name, pod.Spec.NodeName)
			},
		},
	}, nil
}

func (m *DrainManager) newHelper(ctx context.Context) *drain.Helper {
	helper := m.helperTemplate
	helper.Ctx = ctx
	helper.Client = drainClient{Interface: m.client, ctx: ctx}
	return &helper
}

func (m *DrainManager) ListPodsForDeletion(ctx context.Context, nodeName string) (*drain.PodDeleteList, error) {
	return listPodsForDeletion(m.newHelper(ctx), nodeName)
}

func listPodsForDeletion(helper *drain.Helper, nodeName string) (*drain.PodDeleteList, error) {
	if err := helper.Ctx.Err(); err != nil {
		return nil, err
	}
	list, errs := helper.GetPodsForDeletion(nodeName)
	if err := helper.Ctx.Err(); err != nil {
		return nil, err
	}
	if len(errs) != 0 {
		return list, fmt.Errorf("list pods for eviction: %w", errors.Join(errs...))
	}
	return list, nil
}

func sortedDrainPods(list *drain.PodDeleteList) []corev1.Pod {
	pods := list.Pods()
	slices.SortFunc(pods, func(a, b corev1.Pod) int {
		return cmp.Or(cmp.Compare(a.Namespace, b.Namespace), cmp.Compare(a.Name, b.Name))
	})
	return pods
}

func (m *DrainManager) DrainNextBatch(ctx context.Context, nodeName string) (DrainResult, error) {
	return m.drainNextBatch(ctx, nodeName, nil)
}

func (m *DrainManager) drainNextBatch(ctx context.Context, nodeName string, onPending func([]corev1.Pod) error) (DrainResult, error) {
	batchCtx, cancel := context.WithTimeout(ctx, m.config.BatchTimeout)
	defer cancel()
	helper := m.newHelper(batchCtx) // Leave Helper.Timeout at zero; this context owns the deadline.
	list, err := listPodsForDeletion(helper, nodeName)
	if list != nil {
		if warnings := list.Warnings(); warnings != "" {
			klog.Warning(warnings)
		}
	}
	if err != nil {
		return DrainResult{}, err
	}
	pods := sortedDrainPods(list)
	if err := batchCtx.Err(); err != nil {
		return DrainResult{}, err
	}
	if len(pods) == 0 {
		return DrainResult{PendingKnown: true, Completed: true}, nil
	}
	if onPending != nil {
		if err := onPending(pods); err != nil {
			return DrainResult{}, err
		}
	}

	evictions := &observedEvictions{Interface: helper.Client}
	helper.Client = evictions
	batch := pods[:min(len(pods), m.config.BatchSize)]
	result := DrainResult{Processed: len(batch)}
	// shortcut: kubectl joins all workers but its retry sleep isn't cancellable; revisit when upstream makes it so.
	batchErr := helper.DeleteOrEvictPods(batch)
	if err := ctx.Err(); err != nil {
		return result, err
	}
	// Kubectl may format the context error as text. Preserve the actual deadline error.
	batchErr = errors.Join(batchCtx.Err(), batchErr)

	// Use the parent context so a timed-out batch can still report partial progress.
	ready, err := m.ListPodsForDeletion(ctx, nodeName)
	if err != nil {
		return result, errors.Join(batchErr, err)
	}
	pending := sortedDrainPods(ready)
	if err := ctx.Err(); err != nil {
		return result, err
	}
	result.PendingKnown = true
	if len(pending) == 0 {
		result.Completed = true
		return result, nil
	}
	result.PendingPods = pending
	if err := evictions.blocked(pending); err != nil {
		batchErr = errors.Join(batchErr, err)
	}
	return result, batchErr
}

// writer sends kubectl drain output to klog.
type writer struct {
	logFunc func(args ...interface{})
}

func (w writer) Write(p []byte) (int, error) {
	w.logFunc(string(p))
	return len(p), nil
}
