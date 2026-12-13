package controller

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"strings"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	. "github.com/onsi/gomega"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/kubernetes/fake"
	"k8s.io/client-go/rest"
	clienttesting "k8s.io/client-go/testing"
	"k8s.io/kubectl/pkg/cmd/util"
	"k8s.io/utils/ptr"
)

const drainTestNode = "test-node"

func TestDrainConfig(t *testing.T) {
	g := NewWithT(t)
	cs := fake.NewSimpleClientset(drainTestPods(drainTestNode, 1)...)
	for _, config := range []DrainConfig{
		{0, time.Minute, time.Second}, {-1, time.Minute, time.Second},
		{5, 0, time.Second}, {5, -time.Minute, time.Second},
		{5, time.Minute, 0}, {5, time.Minute, -time.Second},
	} {
		_, err := NewDrainManager(cs, config)
		g.Expect(err).To(HaveOccurred(), "%+v", config)
	}
	manager, err := NewDrainManager(cs, DrainConfig{5, time.Minute, time.Second})
	g.Expect(err).NotTo(HaveOccurred())
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	helper := manager.newHelper(ctx)
	other := manager.newHelper(t.Context())
	g.Expect(helper).NotTo(BeIdenticalTo(other))
	g.Expect(helper.Ctx).To(BeIdenticalTo(ctx))
	g.Expect(helper.Client.(drainClient).ctx).To(BeIdenticalTo(ctx))
	g.Expect(other.Ctx).To(BeIdenticalTo(t.Context()))
	g.Expect(helper.Force && helper.DeleteEmptyDirData && helper.IgnoreAllDaemonSets).To(BeTrue())
	g.Expect(helper.DisableEviction).To(BeFalse())
	g.Expect(helper.GracePeriodSeconds).To(Equal(-1))
	g.Expect(helper.DryRunStrategy).To(Equal(util.DryRunNone))
	g.Expect(helper.Timeout).To(BeZero())
	g.Expect(helper.EvictErrorRetryDelay).To(Equal(time.Second))

	result, err := manager.DrainNextBatch(t.Context(), drainTestNode)
	g.Expect(err).To(MatchError(ContainSubstring("requires a context-aware REST client")))
	g.Expect(result.PendingKnown && !result.Completed).To(BeTrue())
}

func TestDrainNextBatchConcurrency(t *testing.T) {
	for _, tc := range []struct {
		pods, batchSize int
		batches         []int
	}{
		{0, DefaultDrainBatchSize, []int{0}},
		{1, DefaultDrainBatchSize, []int{1}},
		{20, DefaultDrainBatchSize, []int{20}},
		{21, DefaultDrainBatchSize, []int{20, 1}},
		{53, DefaultDrainBatchSize, []int{20, 20, 13}},
		{13, 5, []int{5, 5, 3}},
		{3, 1, []int{1, 1, 1}},
	} {
		t.Run(fmt.Sprintf("pods=%d/batch=%d", tc.pods, tc.batchSize), func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				g := NewWithT(t)
				server := newDrainTestServer(drainTestPods(drainTestNode, tc.pods)...)
				manager := newTestDrainManager(t, server.roundTrip, DrainConfig{tc.batchSize, time.Minute, time.Second})
				remaining := tc.pods
				for _, batchSize := range tc.batches {
					var started atomic.Int32
					evict := make(chan struct{})
					server.evict = func(req *http.Request, name string) error {
						started.Add(1)
						<-evict // Keep every request in flight to measure actual concurrency.
						return server.removePod(req.Context(), name)
					}
					var result DrainResult
					var err error
					done := make(chan struct{})
					go func() {
						defer close(done)
						result, err = manager.DrainNextBatch(t.Context(), drainTestNode)
					}()
					synctest.Wait()
					inFlight := started.Load()
					close(evict)
					<-done
					remaining -= batchSize
					g.Expect(err).NotTo(HaveOccurred())
					g.Expect(inFlight).To(Equal(int32(batchSize)))
					g.Expect(started.Load()).To(Equal(inFlight))
					g.Expect(result.Processed).To(Equal(batchSize))
					g.Expect(result.PendingKnown).To(BeTrue())
					g.Expect(result.PendingPods).To(HaveLen(remaining))
					g.Expect(result.Completed).To(Equal(remaining == 0))
					g.Expect(server.gets.Load()).To(Equal(int32(tc.pods - remaining)))
					for i, pod := range result.PendingPods {
						g.Expect(pod.Name).To(Equal(fmt.Sprintf("pod-%02d", tc.pods-remaining+i)))
					}
				}
			})
		})
	}
}

func TestDrainPDBRetryWaitsForDeletion(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		g := NewWithT(t)
		server := newDrainTestServer(drainTestPods(drainTestNode, 1)...)
		delay := 2 * time.Second
		var attempts []time.Time
		server.evict = func(_ *http.Request, name string) error {
			attempts = append(attempts, time.Now())
			if len(attempts) < 3 {
				return apierrors.NewTooManyRequests("PDB blocks eviction", 0)
			}
			go func() {
				time.Sleep(1500 * time.Millisecond)
				if err := server.removePod(t.Context(), name); err != nil {
					t.Error(err)
				}
			}()
			return nil
		}
		manager := newTestDrainManager(t, server.roundTrip, DrainConfig{5, time.Minute, delay})
		result, err := manager.DrainNextBatch(t.Context(), drainTestNode)
		g.Expect(err).NotTo(HaveOccurred())
		g.Expect(result.Completed).To(BeTrue())
		g.Expect(attempts).To(HaveLen(3))
		g.Expect(attempts[1].Sub(attempts[0])).To(Equal(delay))
		g.Expect(attempts[2].Sub(attempts[1])).To(Equal(delay))
		g.Expect(time.Since(attempts[2])).To(Equal(2*time.Second), "eviction accepted before the Pod disappeared")
	})
}

func TestDrainPDBRetryStopsOnCancel(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		g := NewWithT(t)
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		server := newDrainTestServer(drainTestPods(drainTestNode, 1)...)
		var attempts atomic.Int32
		server.evict = func(*http.Request, string) error {
			attempts.Add(1)
			return apierrors.NewTooManyRequests("PDB blocks eviction", 0)
		}
		delay := 2 * time.Second
		manager := newTestDrainManager(t, server.roundTrip, DrainConfig{5, time.Minute, delay})
		done := make(chan struct{})
		var err error
		var result DrainResult
		go func() {
			defer close(done)
			result, err = manager.DrainNextBatch(ctx, drainTestNode)
		}()
		synctest.Wait() // The worker is now in kubectl's non-cancellable retry sleep.
		g.Expect(attempts.Load()).To(Equal(int32(1)))
		start := time.Now()
		cancel()
		<-done // synctest also verifies the bubble has no leftover goroutines.
		g.Expect(time.Since(start)).To(Equal(delay))
		g.Expect(errors.Is(err, context.Canceled)).To(BeTrue(), "%v", err)
		g.Expect(result.PendingKnown).To(BeFalse())
		g.Expect(attempts.Load()).To(Equal(int32(1)))
		g.Expect(server.lists.Load()).To(Equal(int32(1)), "don't refresh inventory after losing the lease context")
	})
}

func TestDrainTimeoutRefreshesInventory(t *testing.T) {
	for _, mode := range []string{"pod remains", "pod gone", "refresh fails"} {
		t.Run(mode, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				g := NewWithT(t)
				server := newDrainTestServer(drainTestPods(drainTestNode, 1)...)
				server.evict = func(*http.Request, string) error { return nil } // Accepted but not terminated.
				timeout := 1500 * time.Millisecond
				manager := newTestDrainManager(t, func(req *http.Request) (*http.Response, error) {
					if req.URL.Path == "/api/v1/pods" && server.lists.Load() == 1 {
						if deadline, ok := req.Context().Deadline(); ok {
							t.Errorf("refresh inherited the expired batch deadline %v", deadline)
						}
						switch mode {
						case "pod gone":
							return leaseTestResponse(http.StatusOK, &corev1.PodList{})
						case "refresh fails":
							return nil, errors.New("inventory refresh failed")
						}
					}
					return server.roundTrip(req)
				}, DrainConfig{5, timeout, time.Second})
				start := time.Now()
				result, err := manager.DrainNextBatch(t.Context(), drainTestNode)
				g.Expect(time.Since(start)).To(Equal(timeout))
				g.Expect(result.Processed).To(Equal(1))
				if mode == "pod gone" {
					g.Expect(err).NotTo(HaveOccurred())
					g.Expect(result.Completed && result.PendingKnown).To(BeTrue())
					return
				}
				g.Expect(errors.Is(err, context.DeadlineExceeded)).To(BeTrue(), "%v", err)
				g.Expect(result.Completed).To(BeFalse())
				if mode == "refresh fails" {
					g.Expect(err.Error()).To(ContainSubstring("inventory refresh failed"))
					g.Expect(result.PendingKnown).To(BeFalse())
					return
				}
				g.Expect(result.PendingKnown).To(BeTrue())
				g.Expect(podNames(result.PendingPods)).To(Equal([]string{"pod-00"}))
				server.evict = nil
				result, err = manager.DrainNextBatch(t.Context(), drainTestNode)
				g.Expect(err).NotTo(HaveOccurred())
				g.Expect(result.Completed).To(BeTrue())
			})
		})
	}
}

func TestDrainUsesOfficialPodFilters(t *testing.T) {
	g := NewWithT(t)
	pod := func(name string) *corev1.Pod { return getTestPod(name, drainTestNode) }
	daemon, mirror, emptyDir, bare := pod("daemon"), pod("mirror"), pod("emptydir"), pod("bare")
	daemon.OwnerReferences = []metav1.OwnerReference{{APIVersion: "apps/v1", Kind: "DaemonSet", Name: "agent", Controller: ptr.To(true)}}
	mirror.Annotations = map[string]string{corev1.MirrorPodAnnotationKey: "mirror"}
	emptyDir.Spec.Volumes = []corev1.Volume{{Name: "data", VolumeSource: corev1.VolumeSource{EmptyDir: &corev1.EmptyDirVolumeSource{}}}}
	cs := fake.NewSimpleClientset(daemon, mirror, emptyDir, bare, &appsv1.DaemonSet{ObjectMeta: metav1.ObjectMeta{Name: "agent", Namespace: testNamespace}})
	manager, err := NewDrainManager(cs, DrainConfig{5, time.Minute, time.Second})
	g.Expect(err).NotTo(HaveOccurred())
	list, err := manager.ListPodsForDeletion(t.Context(), drainTestNode)
	g.Expect(err).NotTo(HaveOccurred())
	g.Expect(podNames(list.Pods())).To(ConsistOf("emptydir", "bare"))
	g.Expect(list.Warnings()).To(ContainSubstring("ignoring DaemonSet-managed Pods"))

	cs.PrependReactor("get", "daemonsets", func(clienttesting.Action) (bool, runtime.Object, error) {
		return true, nil, errors.New("cannot query DaemonSets")
	})
	list, err = manager.ListPodsForDeletion(t.Context(), drainTestNode)
	g.Expect(err).To(MatchError(ContainSubstring("cannot query DaemonSets")))
	g.Expect(list.Pods()).To(HaveLen(2), "a non-nil list with allowed pods must not override fatal filter errors")
	cs.ClearActions()
	result, err := manager.DrainNextBatch(t.Context(), drainTestNode)
	g.Expect(err).To(MatchError(ContainSubstring("cannot query DaemonSets")))
	g.Expect(result).To(Equal(DrainResult{}))
	g.Expect(cs.Actions()).To(HaveLen(2), "only the Pod list and DaemonSet lookup may run")
}

func TestDrainDoesNotFallBackToDelete(t *testing.T) {
	g := NewWithT(t)
	server := newDrainTestServer(drainTestPods(drainTestNode, 1)...)
	manager := newTestDrainManager(t, func(req *http.Request) (*http.Response, error) {
		if req.URL.Path == "/api/v1" {
			return leaseTestResponse(http.StatusOK, &metav1.APIResourceList{GroupVersion: "v1"})
		}
		if req.Method != http.MethodGet {
			t.Errorf("unexpected mutation without eviction support: %s %s", req.Method, req.URL.Path)
		}
		return server.roundTrip(req)
	}, DrainConfig{5, time.Minute, time.Second})
	result, err := manager.DrainNextBatch(t.Context(), drainTestNode)
	g.Expect(err).To(MatchError(ContainSubstring("does not advertise the pod eviction subresource")))
	g.Expect(result.PendingKnown).To(BeTrue())
	g.Expect(result.PendingPods).To(HaveLen(1))
	g.Expect(result.Completed).To(BeFalse())
}

func podNames(pods []corev1.Pod) (names []string) {
	for _, pod := range pods {
		names = append(names, pod.Name)
	}
	return names
}

func drainTestPods(nodeName string, count int) []runtime.Object {
	var pods []runtime.Object
	for i := range count {
		pods = append(pods, getTestPod(fmt.Sprintf("pod-%02d", i), nodeName))
	}
	return pods
}

// Use the real typed REST client for Discovery, Context, and concurrent requests;
// client-go's fake clientset stores the objects behind that transport.
func newTestDrainManager(t *testing.T, transport leaseTestTransport, config DrainConfig) *DrainManager {
	t.Helper()
	g := NewWithT(t)
	cs, err := kubernetes.NewForConfig(&rest.Config{Host: "https://test", QPS: -1, Transport: transport})
	g.Expect(err).NotTo(HaveOccurred())
	manager, err := NewDrainManager(cs, config)
	g.Expect(err).NotTo(HaveOccurred())
	return manager
}

type drainTestServer struct {
	pods  *fake.Clientset
	evict func(*http.Request, string) error
	lists atomic.Int32
	gets  atomic.Int32
}

func newDrainTestServer(objects ...runtime.Object) *drainTestServer {
	return &drainTestServer{pods: fake.NewSimpleClientset(objects...)}
}

func (s *drainTestServer) removePod(ctx context.Context, name string) error {
	return s.pods.CoreV1().Pods(testNamespace).Delete(ctx, name, metav1.DeleteOptions{})
}

func (s *drainTestServer) roundTrip(req *http.Request) (*http.Response, error) {
	ctx := req.Context()
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	path := req.URL.Path
	var obj runtime.Object
	var err error
	switch {
	case req.Method == http.MethodGet && path == "/api/v1":
		obj = &metav1.APIResourceList{GroupVersion: "v1", APIResources: []metav1.APIResource{
			{Name: "pods/eviction", Kind: "Eviction", Group: "policy", Version: "v1"},
		}}
	case req.Method == http.MethodGet && path == "/api/v1/pods":
		s.lists.Add(1)
		obj, err = s.pods.CoreV1().Pods(metav1.NamespaceAll).List(ctx, metav1.ListOptions{FieldSelector: req.URL.Query().Get("fieldSelector")})
	case req.Method == http.MethodGet && strings.Contains(path, "/pods/"):
		s.gets.Add(1)
		_, name, _ := strings.Cut(path, "/pods/")
		obj, err = s.pods.CoreV1().Pods(testNamespace).Get(ctx, name, metav1.GetOptions{})
	case req.Method == http.MethodPost && strings.HasSuffix(path, "/eviction"):
		_, podPath, _ := strings.Cut(path, "/pods/")
		name := strings.TrimSuffix(podPath, "/eviction")
		if s.evict != nil {
			err = s.evict(req, name)
		} else {
			err = s.removePod(ctx, name)
		}
		obj = &metav1.Status{Status: metav1.StatusSuccess}
	default:
		return nil, fmt.Errorf("unexpected drain request: %s %s", req.Method, path)
	}
	var status *apierrors.StatusError
	if errors.As(err, &status) {
		return leaseTestResponse(int(status.ErrStatus.Code), &status.ErrStatus)
	}
	if err != nil {
		return nil, err
	}
	return leaseTestResponse(http.StatusOK, obj)
}

func TestDrainAlreadyGone(t *testing.T) {
	g := NewWithT(t)
	server := newDrainTestServer(drainTestPods(drainTestNode, 1)...)
	server.evict = func(req *http.Request, name string) error {
		if err := server.removePod(req.Context(), name); err != nil {
			return err
		}
		return apierrors.NewNotFound(schema.GroupResource{Resource: "pods"}, name)
	}
	manager := newTestDrainManager(t, server.roundTrip, DrainConfig{5, time.Minute, time.Second})
	result, err := manager.DrainNextBatch(t.Context(), drainTestNode)
	g.Expect(err).NotTo(HaveOccurred())
	g.Expect(result.Completed).To(BeTrue())
}
