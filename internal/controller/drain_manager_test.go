package controller

import (
	"context"
	"encoding/json"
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
	policyv1 "k8s.io/api/policy/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/kubernetes/fake"
	"k8s.io/client-go/rest"
	clienttesting "k8s.io/client-go/testing"
	"k8s.io/utils/ptr"
)

const drainTestNode = "test-node"

var drainPodsResource = schema.GroupResource{Resource: "pods"}

func TestDrainConfig(t *testing.T) {
	g := NewWithT(t)
	for _, invalid := range []DrainConfig{
		{0, 5, time.Second, time.Second, time.Second}, {5, -1, time.Second, time.Second, time.Second},
		{5, 5, 0, time.Second, time.Second}, {5, 5, time.Second, -time.Second, time.Second},
		{5, 5, time.Second, time.Second, 0},
	} {
		_, err := NewDrainManager(fake.NewSimpleClientset(), invalid)
		g.Expect(err).To(HaveOccurred(), "%+v", invalid)
	}
}

func TestDrainObservesBeforeCompleting(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		g := NewWithT(t)
		server := newDrainTestServer(drainTestPods(drainTestNode, 2)...)
		manager := newTestDrainManager(t, server.roundTrip, defaultDrainConfig(1))
		schedule := newTestSchedule()
		server.evict = func(req *http.Request, name string) error {
			var eviction policyv1.Eviction
			if err := json.NewDecoder(req.Body).Decode(&eviction); err != nil {
				return err
			}
			if eviction.APIVersion != "policy/v1" || eviction.Name != name || eviction.Namespace != testNamespace ||
				eviction.DeleteOptions == nil || eviction.DeleteOptions.GracePeriodSeconds != nil ||
				eviction.DeleteOptions.Preconditions == nil || ptr.Deref(eviction.DeleteOptions.Preconditions.UID, "") != testPodUID(name) {
				t.Errorf("incorrect eviction: %+v (%+v)", eviction, eviction.DeleteOptions)
			}
			return nil // accepted; deletion isn't visible yet
		}
		run := func() DrainResult {
			r, err := manager.DrainOnce(t.Context(), drainTestNode, &schedule, nil, nil)
			g.Expect(err).NotTo(HaveOccurred())
			g.Expect(r.InventoryKnown).To(BeTrue(), "%+v", r)
			return r
		}
		start := time.Now()
		r := run()
		g.Expect(r.Completed).To(BeFalse())
		g.Expect(r.Attempted).To(Equal(1))
		g.Expect(r.Accepted).To(Equal(1))
		g.Expect(podNames(r.PendingPods)).To(Equal([]string{"pod-00", "pod-01"}))
		pod, err := server.pods.CoreV1().Pods(testNamespace).Get(t.Context(), "pod-00", metav1.GetOptions{})
		g.Expect(err).NotTo(HaveOccurred())
		pod.DeletionTimestamp = ptr.To(metav1.NewTime(time.Now().Add(-24 * time.Hour)))
		pod.Status.Phase = corev1.PodFailed
		_, err = server.pods.CoreV1().Pods(testNamespace).Update(t.Context(), pod, metav1.UpdateOptions{})
		g.Expect(err).NotTo(HaveOccurred())
		server.evict = nil // the next pod disappears immediately
		r = run()
		g.Expect(r.Attempted).To(Equal(1), "terminating pods don't consume batch slots")
		g.Expect(r.PendingPods).To(BeEmpty())
		g.Expect(podNames(r.TerminatingPods)).To(Equal([]string{"pod-00"}))
		g.Expect(r.Completed).To(BeFalse())
		lists := server.lists.Load()
		r = run()
		g.Expect(r.Attempted).To(BeZero())
		g.Expect(r.Completed).To(BeFalse())
		g.Expect(server.lists.Load()).To(Equal(lists+1), "no refresh if no eviction was attempted")
		g.Expect(time.Since(start)).To(BeZero(), "do not wait for termination")
		g.Expect(server.removePod(t.Context(), pod.Name)).To(Succeed())
		r = run()
		g.Expect(r.Completed).To(BeTrue())
		g.Expect(r.Attempted).To(BeZero())
	})
}

func TestDrainClassifiesEvictionResults(t *testing.T) {
	for _, tc := range []struct {
		name       string
		err        error
		gone       bool
		blocked    bool
		retryAfter string
		cooldown   time.Duration
	}{
		{"missing endpoint", apierrors.NewNotFound(drainPodsResource, "pod-00"), false, false, "", 5 * time.Second},
		{"pod gone", apierrors.NewNotFound(drainPodsResource, "pod-00"), true, false, "", 0},
		{"conflict", apierrors.NewConflict(drainPodsResource, "pod-00", errors.New("version conflict")), false, true, "", 5 * time.Second},
		{"429 with advice", apierrors.NewTooManyRequests("rate limited", 9), false, true, "", 9 * time.Second},
		{"429 with header", apierrors.NewTooManyRequests("PDB denial", 0), false, true, "30", 30 * time.Second},
		{"forbidden", apierrors.NewForbidden(drainPodsResource, "pod-00", errors.New("denied")), false, true, "", 5 * time.Second},
		{"server error", apierrors.NewInternalError(errors.New("server error")), false, false, "", 5 * time.Second},
		{"network timeout but pod gone", context.DeadlineExceeded, true, false, "", 0},
		{"request timeout", context.DeadlineExceeded, false, false, "", 5 * time.Second},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				g := NewWithT(t)
				server := newDrainTestServer(drainTestPods(drainTestNode, 2)...)
				server.evict = func(req *http.Request, name string) error {
					if name == "pod-01" || tc.gone {
						if err := server.removePod(req.Context(), name); err != nil || name == "pod-01" {
							return err
						}
					}
					if errors.Is(tc.err, context.DeadlineExceeded) {
						<-req.Context().Done()
					}
					return tc.err
				}
				var attempts atomic.Int32
				manager := newTestDrainManager(t, func(req *http.Request) (*http.Response, error) {
					if req.Method == http.MethodDelete {
						t.Error("Eviction errors must not trigger Pod DELETE")
					}
					resp, err := server.roundTrip(req)
					if req.Method == http.MethodPost {
						attempts.Add(1)
						if resp != nil && resp.StatusCode == 429 && tc.retryAfter != "" {
							resp.Header.Set("Retry-After", tc.retryAfter)
						}
					}
					return resp, err
				}, defaultDrainConfig(5))
				schedule := newTestSchedule()
				result, err := manager.DrainOnce(t.Context(), drainTestNode, &schedule, nil, nil)
				g.Expect(err).NotTo(HaveOccurred())
				g.Expect(attempts.Load()).To(Equal(int32(2)))
				g.Expect(result.InventoryKnown).To(BeTrue())
				g.Expect(result.Accepted).To(Equal(1), "one denial must not cancel another eviction")
				g.Expect(result.Completed).To(Equal(tc.gone))
				if tc.gone {
					g.Expect(result.AttemptErr).NotTo(HaveOccurred())
					g.Expect(schedule.attempts).To(BeEmpty())
					return
				}
				g.Expect(result.BlockedErr != nil).To(Equal(tc.blocked))
				g.Expect(result.AttemptErr != nil).To(Equal(!tc.blocked))
				if apierrors.IsNotFound(tc.err) {
					g.Expect(result.AttemptErr).To(MatchError(ContainSubstring("eviction subresource unavailable")))
				}
				g.Expect(result.NextRetryAt.Sub(time.Now())).To(Equal(tc.cooldown))
				g.Expect(result.requeueAfter(time.Now())).To(Equal(tc.cooldown))
				result, err = manager.DrainOnce(t.Context(), drainTestNode, &schedule, nil, nil)
				g.Expect(err).NotTo(HaveOccurred())
				g.Expect(result.Attempted).To(BeZero())
				g.Expect(result.HasEligiblePending).To(BeFalse())
				if tc.blocked {
					g.Expect(podNames(result.BlockedPods)).To(Equal([]string{"pod-00"}))
				}
				time.Sleep(tc.cooldown)
				server.evict = func(*http.Request, string) error { return nil }
				result, err = manager.DrainOnce(t.Context(), drainTestNode, &schedule, nil, nil)
				g.Expect(err).NotTo(HaveOccurred())
				g.Expect(result.Completed).To(BeFalse(), "accepted is not deleted")
				g.Expect(result.Accepted).To(Equal(1))
				g.Expect(result.BlockedPods).To(BeEmpty())
				g.Expect(result.AttemptErr).NotTo(HaveOccurred())
			})
		})
	}
}

func TestDrainFailsClosedWhenDispatchCannotBeVerified(t *testing.T) {
	g := NewWithT(t)
	server := newDrainTestServer(drainTestPods(drainTestNode, 1)...)
	manager := newTestDrainManager(t, server.roundTrip, defaultDrainConfig(1))
	schedule := newTestSchedule()
	verifyErr := errors.New("APIReader unavailable")
	result, err := manager.DrainOnce(t.Context(), drainTestNode, &schedule, nil, func(ctx context.Context) error {
		_, hasDeadline := ctx.Deadline()
		g.Expect(hasDeadline).To(BeTrue())
		return verifyErr
	})
	g.Expect(err).NotTo(HaveOccurred())
	g.Expect(errors.Is(result.DispatchErr, verifyErr)).To(BeTrue())
	g.Expect(result.Started && result.InventoryKnown && !result.Completed).To(BeTrue())
	g.Expect(result.Attempted).To(BeZero())
	g.Expect(result.requeueAfter(time.Now())).To(Equal(DrainErrorRequeueInterval))
}

func TestDrainFinalObservationFailure(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		g := NewWithT(t)
		server := newDrainTestServer(drainTestPods(drainTestNode, 1)...)
		start := time.Now()
		manager := newTestDrainManager(t, func(req *http.Request) (*http.Response, error) {
			if req.URL.Path == "/api/v1/pods" && server.lists.Load() == 1 {
				deadline, ok := req.Context().Deadline()
				g.Expect(ok).To(BeTrue())
				g.Expect(deadline.Sub(start)).To(Equal(DefaultDrainRoundTimeout))
				<-req.Context().Done()
				return nil, req.Context().Err()
			}
			return server.roundTrip(req)
		}, defaultDrainConfig(5))
		schedule := newTestSchedule()
		result, err := manager.DrainOnce(t.Context(), drainTestNode, &schedule, nil, nil)
		g.Expect(err).NotTo(HaveOccurred())
		g.Expect(result.Accepted).To(Equal(1))
		g.Expect(result.InventoryErr).To(MatchError(context.DeadlineExceeded))
		g.Expect(result.BudgetExhausted && result.HasInventory).To(BeTrue())
		g.Expect(result.InventoryKnown || result.Completed).To(BeFalse())
		g.Expect(podNames(result.PendingPods)).To(Equal([]string{"pod-00"}))
	})
}

func TestDrainBoundedDispatch(t *testing.T) {
	for _, mode := range []string{"batch limit", "cancel", "budget"} {
		t.Run(mode, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				g := NewWithT(t)
				ctx, cancel := context.WithCancel(t.Context())
				defer cancel()
				server := newDrainTestServer(drainTestPods(drainTestNode, 9)...)
				var started, active atomic.Int32
				finish := make(chan struct{})
				server.evict = func(req *http.Request, name string) error {
					started.Add(1)
					if active.Add(1) > 2 {
						t.Error("eviction concurrency exceeded")
					}
					defer active.Add(-1)
					switch mode {
					case "batch limit":
						<-finish
						if name == "pod-02" {
							time.Sleep(time.Millisecond) // finish after pod-03 or pod-04
						}
						return nil
					default:
						<-req.Context().Done()
						<-finish // the manager must join, even after cancellation
						return req.Context().Err()
					}
				}
				config := defaultDrainConfig(5)
				config.EvictionConcurrency = 2
				config.EvictionRequestTimeout = time.Minute
				manager := newTestDrainManager(t, server.roundTrip, config)
				schedule := newTestSchedule()
				var result DrainResult
				var err error
				done := make(chan struct{})
				go func() {
					defer close(done)
					result, err = manager.DrainOnce(ctx, drainTestNode, &schedule, nil, nil)
				}()
				synctest.Wait()
				g.Expect(started.Load()).To(Equal(int32(2)))
				if mode == "cancel" {
					cancel()
				} else if mode == "budget" {
					time.Sleep(12 * time.Second)
				}
				synctest.Wait()
				g.Expect(done).NotTo(BeClosed())
				close(finish)
				<-done
				g.Expect(active.Load()).To(BeZero())
				want := 2
				if mode == "batch limit" {
					want = 5
				}
				g.Expect(started.Load()).To(Equal(int32(want)))
				g.Expect(result.Attempted).To(Equal(want))
				g.Expect(schedule.cursor.name).To(Equal(fmt.Sprintf("pod-%02d", want-1)))
				g.Expect(schedule.attempts).To(HaveLen(want))
				g.Expect(result.BudgetExhausted).To(Equal(mode == "budget"))
				if mode == "cancel" {
					g.Expect(err).To(MatchError(context.Canceled))
					g.Expect(server.lists.Load()).To(Equal(int32(1)))
				} else {
					g.Expect(err).NotTo(HaveOccurred())
					g.Expect(result.InventoryKnown).To(BeTrue())
					g.Expect(server.lists.Load()).To(Equal(int32(2)))
				}
			})
		})
	}
}

func TestDrainUsesOfficialPodFilters(t *testing.T) {
	g := NewWithT(t)
	pod := func(name string) *corev1.Pod { return getTestPod(name, drainTestNode) }
	daemon, orphan, mirror, emptyDir, bare := pod("daemon"), pod("orphan"), pod("mirror"), pod("emptydir"), pod("bare")
	daemon.OwnerReferences = []metav1.OwnerReference{{APIVersion: "apps/v1", Kind: "DaemonSet", Name: "agent", Controller: ptr.To(true)}}
	orphan.OwnerReferences = []metav1.OwnerReference{{APIVersion: "apps/v1", Kind: "DaemonSet", Name: "gone", Controller: ptr.To(true)}}
	mirror.Annotations = map[string]string{corev1.MirrorPodAnnotationKey: "mirror"}
	emptyDir.Spec.Volumes = []corev1.Volume{{Name: "data", VolumeSource: corev1.VolumeSource{EmptyDir: &corev1.EmptyDirVolumeSource{}}}}
	bare.DeletionTimestamp = ptr.To(metav1.NewTime(time.Now().Add(-24 * time.Hour)))
	cs := fake.NewSimpleClientset(daemon, orphan, mirror, emptyDir, bare, &appsv1.DaemonSet{ObjectMeta: metav1.ObjectMeta{Name: "agent", Namespace: testNamespace}})
	manager, err := NewDrainManager(cs, defaultDrainConfig(5))
	g.Expect(err).NotTo(HaveOccurred())
	list, err := manager.ListPodsForDeletion(t.Context(), drainTestNode)
	g.Expect(err).NotTo(HaveOccurred())
	g.Expect(podNames(list.Pods())).To(ConsistOf("emptydir", "bare", "orphan"))
	g.Expect(list.Warnings()).To(ContainSubstring("ignoring DaemonSet-managed Pods"))

	cs.PrependReactor("get", "daemonsets", func(clienttesting.Action) (bool, runtime.Object, error) {
		return true, nil, errors.New("cannot query DaemonSets")
	})
	list, err = manager.ListPodsForDeletion(t.Context(), drainTestNode)
	g.Expect(err).To(MatchError(ContainSubstring("cannot query DaemonSets")))
	g.Expect(list.Pods()).To(HaveLen(2), "allowed pods must not override fatal filter errors")
	cs.ClearActions()
	schedule := newTestSchedule()
	result, err := manager.DrainOnce(t.Context(), drainTestNode, &schedule, nil, nil)
	g.Expect(err).NotTo(HaveOccurred())
	g.Expect(result.InventoryErr).To(MatchError(ContainSubstring("cannot query DaemonSets")))
	g.Expect(result.InventoryKnown || result.Completed).To(BeFalse())
	g.Expect(cs.Actions()).To(HaveLen(3), "only the Pod list and DaemonSet lookups may run")
}

func podNames(pods []corev1.Pod) (names []string) {
	for _, pod := range pods {
		names = append(names, pod.Name)
	}
	return names
}

func testPodUID(name string) types.UID { return types.UID("uid-" + name) }

func newDrainTestPod(name, nodeName string) *corev1.Pod {
	pod := getTestPod(name, nodeName)
	pod.UID = testPodUID(name)
	return pod
}

func drainTestPods(nodeName string, count int) []runtime.Object {
	var pods []runtime.Object
	for i := range count {
		pods = append(pods, newDrainTestPod(fmt.Sprintf("pod-%02d", i), nodeName))
	}
	return pods
}

func newTestSchedule() drainSchedule { return drainSchedule{attempts: make(map[podKey]podAttempt)} }

// Use a real typed REST client for Context, UID serialization and concurrent requests.
func newTestDrainManager(t *testing.T, transport leaseTestTransport, config DrainConfig) *DrainManager {
	t.Helper()
	g := NewWithT(t)
	manager, err := createDrainer(&rest.Config{Host: "https://test", QPS: -1, Transport: transport}, config.BatchSize)
	g.Expect(err).NotTo(HaveOccurred())
	manager.config = config
	return manager
}

type drainTestServer struct {
	pods  *fake.Clientset
	evict func(*http.Request, string) error
	lists atomic.Int32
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
	case req.Method == http.MethodGet && path == "/api/v1/pods":
		s.lists.Add(1)
		obj, err = s.pods.CoreV1().Pods(metav1.NamespaceAll).List(ctx, metav1.ListOptions{FieldSelector: req.URL.Query().Get("fieldSelector")})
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
