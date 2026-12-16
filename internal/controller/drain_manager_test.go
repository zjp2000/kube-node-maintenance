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
	"k8s.io/client-go/kubernetes"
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
		{0, time.Second, time.Second},
		{5, -time.Second, time.Second},
		{5, time.Second, 0},
	} {
		_, err := NewDrainManager(fake.NewSimpleClientset(), invalid)
		g.Expect(err).To(HaveOccurred(), "%+v", invalid)
	}
}

func TestDrainObservesBeforeCompleting(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		g := NewWithT(t)
		server := newDrainTestServer(drainTestPods(drainTestNode, 2)...)
		manager := newTestDrainManager(t, server.roundTrip, DefaultDrainConfig())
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
		run := func() *DrainResult {
			before := server.lists.Load()
			r, err := observeAndEvict(t.Context(), manager, drainTestNode)
			g.Expect(err).NotTo(HaveOccurred())
			g.Expect(server.lists.Load()).To(Equal(before + 1))
			return r
		}
		start := time.Now()
		r := run()
		g.Expect(r.Completed()).To(BeFalse())
		g.Expect(podNames(r.PendingPods)).To(ConsistOf("pod-00", "pod-01"))

		server.evict = func(req *http.Request, name string) error {
			if name == "pod-01" {
				return server.removePod(req.Context(), name)
			}
			pods := server.pods.CoreV1().Pods(testNamespace)
			pod, err := pods.Get(req.Context(), name, metav1.GetOptions{})
			if err != nil {
				return err
			}
			pod.DeletionTimestamp = ptr.To(metav1.NewTime(time.Now().Add(-24 * time.Hour)))
			pod.Status.Phase = corev1.PodFailed
			_, err = pods.Update(req.Context(), pod, metav1.UpdateOptions{})
			return err
		}
		r = run()
		g.Expect(r.PendingPods).To(HaveLen(2), "eviction does not rewrite the inventory")
		r = run()
		g.Expect(r.PendingPods).To(BeEmpty())
		g.Expect(podNames(r.TerminatingPods)).To(Equal([]string{"pod-00"}))
		g.Expect(r.Completed()).To(BeFalse())
		lists := server.lists.Load()
		r = run()
		g.Expect(r.Completed()).To(BeFalse())
		g.Expect(server.lists.Load()).To(Equal(lists+1), "no refresh if no eviction was attempted")
		g.Expect(time.Since(start)).To(BeZero(), "do not wait for termination")
		g.Expect(server.removePod(t.Context(), "pod-00")).To(Succeed())
		r = run()
		g.Expect(r.Completed()).To(BeTrue())
	})
}

func TestDrainClassifiesEvictionResults(t *testing.T) {
	missing := apierrors.NewNotFound(drainPodsResource, "pod-00")
	denied := apierrors.NewTooManyRequests("PDB denial", 0)
	conflict := apierrors.NewConflict(drainPodsResource, "pod-00", errors.New("version conflict"))
	for _, tc := range []struct {
		name, change string
		err          error
		blocked      bool
	}{
		{"missing endpoint", "", missing, false},
		{"pod gone", "deleted", missing, false},
		{"pod terminating", "terminating", denied, true},
		{"pod replaced", "replaced", conflict, false},
		{"conflict", "", conflict, false},
		{"PDB denial", "", denied, true},
		{"forbidden", "", apierrors.NewForbidden(drainPodsResource, "pod-00", errors.New("denied")), false},
		{"invalid", "", apierrors.NewInvalid(schema.GroupKind{Kind: "Eviction"}, "pod-00", nil), false},
		{"server error", "", apierrors.NewInternalError(errors.New("server error")), false},
		{"HTTP request timeout", "", apierrors.NewGenericServerResponse(http.StatusRequestTimeout, "POST", drainPodsResource, "pod-00", "timeout", 0, false), false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			g := NewWithT(t)
			server := newDrainTestServer(drainTestPods(drainTestNode, 2)...)
			server.evict = func(req *http.Request, name string) error {
				ctx := req.Context()
				if name == "pod-01" {
					return server.removePod(ctx, name)
				}
				pods := server.pods.CoreV1().Pods(testNamespace)
				switch tc.change {
				case "deleted":
					if err := server.removePod(ctx, name); err != nil {
						return err
					}
				case "terminating":
					pod := newDrainTestPod(name, drainTestNode)
					pod.DeletionTimestamp = ptr.To(metav1.Now())
					if _, err := pods.Update(ctx, pod, metav1.UpdateOptions{}); err != nil {
						return err
					}
				case "replaced":
					if err := server.removePod(ctx, name); err != nil {
						return err
					}
					pod := newDrainTestPod(name, drainTestNode)
					pod.UID = "replacement"
					if _, err := pods.Create(ctx, pod, metav1.CreateOptions{}); err != nil {
						return err
					}
				}
				return tc.err
			}
			manager := newTestDrainManager(t, func(req *http.Request) (*http.Response, error) {
				if req.Method == http.MethodDelete {
					t.Error("Eviction errors must not trigger Pod DELETE")
				}
				return server.roundTrip(req)
			}, DefaultDrainConfig())
			result, err := observeAndEvict(t.Context(), manager, drainTestNode)
			g.Expect(result.Completed()).To(BeFalse())
			g.Expect(podNames(result.PendingPods)).To(ConsistOf("pod-00", "pod-01"))
			g.Expect(server.lists.Load()).To(Equal(int32(1)))
			if tc.blocked {
				g.Expect(err).NotTo(HaveOccurred())
				g.Expect(podNames(result.BlockedPods)).To(Equal([]string{"pod-00"}))
			} else {
				g.Expect(apierrors.ReasonForError(err)).To(Equal(apierrors.ReasonForError(tc.err)))
				g.Expect(result.BlockedPods).To(BeEmpty())
				if apierrors.IsNotFound(tc.err) {
					g.Expect(err).To(MatchError(ContainSubstring("eviction subresource unavailable")))
				}
			}
			next, err := manager.Observe(t.Context(), drainTestNode)
			g.Expect(err).NotTo(HaveOccurred())
			g.Expect(podNames(next.PendingPods)).NotTo(ContainElement("pod-01"), "one failed eviction did not stop the other")
			g.Expect(next.Completed()).To(Equal(tc.change == "deleted"))
			if tc.change == "terminating" {
				g.Expect(podNames(next.TerminatingPods)).To(Equal([]string{"pod-00"}))
			}
			if tc.change == "replaced" {
				g.Expect(next.PendingPods).To(HaveLen(1))
				g.Expect(next.PendingPods[0].UID).To(Equal(types.UID("replacement")))
			}
		})
	}
}

func TestDrainRequestTimeoutDoesNotStopDispatch(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		g := NewWithT(t)
		server := newDrainTestServer(drainTestPods(drainTestNode, 2)...)
		server.evict = func(req *http.Request, name string) error {
			if name == "pod-00" {
				<-req.Context().Done()
				return req.Context().Err()
			}
			return server.removePod(req.Context(), name)
		}
		config := DefaultDrainConfig()
		config.EvictionConcurrency = 1
		manager := newTestDrainManager(t, server.roundTrip, config)
		start := time.Now()
		result, err := observeAndEvict(t.Context(), manager, drainTestNode)
		g.Expect(err).To(MatchError(context.DeadlineExceeded))
		g.Expect(time.Since(start)).To(Equal(DefaultEvictionRequestTimeout))
		g.Expect(result.PendingPods).To(HaveLen(2))
		next, err := manager.Observe(t.Context(), drainTestNode)
		g.Expect(err).NotTo(HaveOccurred())
		g.Expect(podNames(next.PendingPods)).To(Equal([]string{"pod-00"}))
	})
}

func TestDrainRetryAfterIsBoundedByRequestContext(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		g := NewWithT(t)
		server := newDrainTestServer(drainTestPods(drainTestNode, 1)...)
		server.evict = func(*http.Request, string) error { return apierrors.NewTooManyRequests("rate limited", 0) }
		var posts atomic.Int32
		manager := newTestDrainManager(t, func(req *http.Request) (*http.Response, error) {
			resp, err := server.roundTrip(req)
			if req.Method == http.MethodPost && resp != nil {
				posts.Add(1)
				resp.Header.Set("Retry-After", "30")
			}
			return resp, err
		}, DefaultDrainConfig())

		start := time.Now()
		result, err := observeAndEvict(t.Context(), manager, drainTestNode)
		g.Expect(err).To(MatchError(context.DeadlineExceeded))
		g.Expect(time.Since(start)).To(Equal(DefaultEvictionRequestTimeout))
		g.Expect(posts.Load()).To(Equal(int32(1)))
		g.Expect(result.Completed()).To(BeFalse())

		server.evict = nil
		result, err = observeAndEvict(t.Context(), manager, drainTestNode)
		g.Expect(err).NotTo(HaveOccurred())
		g.Expect(posts.Load()).To(Equal(int32(2)), "the next round must not inherit Retry-After")
		g.Expect(result.Completed()).To(BeFalse())
		result, err = manager.Observe(t.Context(), drainTestNode)
		g.Expect(err).NotTo(HaveOccurred())
		g.Expect(result.Completed()).To(BeTrue())
	})
}

func TestDrainDoesNotListAfterEviction(t *testing.T) {
	g := NewWithT(t)
	server := newDrainTestServer(drainTestPods(drainTestNode, 2)...)
	server.evict = func(req *http.Request, name string) error {
		if name == "pod-00" {
			return apierrors.NewTooManyRequests("PDB denial", 0)
		}
		return server.removePod(req.Context(), name)
	}
	manager := newTestDrainManager(t, func(req *http.Request) (*http.Response, error) {
		if req.URL.Path == "/api/v1/pods" && server.lists.Load() != 0 {
			t.Error("unexpected second Pod List")
		}
		return server.roundTrip(req)
	}, DefaultDrainConfig())
	result, err := observeAndEvict(t.Context(), manager, drainTestNode)
	g.Expect(err).NotTo(HaveOccurred())
	g.Expect(server.lists.Load()).To(Equal(int32(1)))
	g.Expect(podNames(result.PendingPods)).To(ConsistOf("pod-00", "pod-01"))
	g.Expect(podNames(result.BlockedPods)).To(Equal([]string{"pod-00"}))
	g.Expect(result.Completed()).To(BeFalse())
}

func TestDrainBoundedDispatch(t *testing.T) {
	for _, mode := range []string{"all pods", "cancel", "budget"} {
		t.Run(mode, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				g := NewWithT(t)
				ctx, cancel := context.WithCancel(t.Context())
				defer cancel()
				const total = 53
				server := newDrainTestServer(drainTestPods(drainTestNode, total)...)
				var started, active atomic.Int32
				finish := make(chan struct{})
				oneSlot := make(chan struct{})
				server.evict = func(req *http.Request, _ string) error {
					started.Add(1)
					if active.Add(1) > DefaultEvictionConcurrency {
						t.Error("eviction concurrency exceeded")
					}
					defer active.Add(-1)
					if mode != "all pods" {
						<-req.Context().Done()
					} else if strings.HasSuffix(req.URL.Path, "/pod-00/eviction") {
						<-oneSlot
						return nil
					}
					<-finish // the manager must join, even after cancellation
					return req.Context().Err()
				}
				config := DefaultDrainConfig()
				if mode == "budget" {
					config.EvictionRequestTimeout = time.Minute
				}
				manager := newTestDrainManager(t, server.roundTrip, config)
				var result *DrainResult
				var err error
				done := make(chan struct{})
				go func() {
					defer close(done)
					result, err = observeAndEvict(ctx, manager, drainTestNode)
				}()
				synctest.Wait()
				g.Expect(started.Load()).To(Equal(int32(DefaultEvictionConcurrency)))
				if mode == "cancel" {
					cancel()
				} else if mode == "budget" {
					time.Sleep(DefaultDrainRoundTimeout)
				} else {
					close(oneSlot)
					synctest.Wait()
					g.Expect(started.Load()).To(Equal(int32(DefaultEvictionConcurrency+1)), "a free slot should dispatch without waiting for a batch")
				}
				synctest.Wait()
				g.Expect(done).NotTo(BeClosed())
				close(finish)
				<-done
				g.Expect(active.Load()).To(BeZero())
				want := DefaultEvictionConcurrency
				if mode == "all pods" {
					want = total
				}
				g.Expect(started.Load()).To(Equal(int32(want)))
				if mode == "cancel" {
					g.Expect(err).To(MatchError(context.Canceled))
					g.Expect(server.lists.Load()).To(Equal(int32(1)))
				} else {
					g.Expect(err).NotTo(HaveOccurred())
					g.Expect(result.PendingPods).To(HaveLen(total))
					g.Expect(server.lists.Load()).To(Equal(int32(1)))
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
	manager, err := NewDrainManager(cs, DefaultDrainConfig())
	g.Expect(err).NotTo(HaveOccurred())
	result, err := manager.Observe(t.Context(), drainTestNode)
	g.Expect(err).NotTo(HaveOccurred())
	g.Expect(podNames(result.PendingPods)).To(ConsistOf("emptydir", "orphan"))
	g.Expect(podNames(result.TerminatingPods)).To(Equal([]string{"bare"}))

	cs.PrependReactor("get", "daemonsets", func(clienttesting.Action) (bool, runtime.Object, error) {
		return true, nil, errors.New("cannot query DaemonSets")
	})
	cs.ClearActions()
	result, err = observeAndEvict(t.Context(), manager, drainTestNode)
	g.Expect(err).To(MatchError(ContainSubstring("cannot query DaemonSets")))
	g.Expect(result).To(BeNil(), "allowed pods must not override fatal filter errors")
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

// Use a real typed REST client for Context, UID serialization and concurrent requests.
func newTestDrainManager(t *testing.T, transport leaseTestTransport, config DrainConfig) *DrainManager {
	t.Helper()
	g := NewWithT(t)
	cs, err := kubernetes.NewForConfig(&rest.Config{Host: "https://test", QPS: -1, Transport: transport})
	g.Expect(err).NotTo(HaveOccurred())
	manager, err := NewDrainManager(cs, config)
	g.Expect(err).NotTo(HaveOccurred())
	return manager
}

func observeAndEvict(ctx context.Context, manager *DrainManager, node string) (*DrainResult, error) {
	ctx, cancel := context.WithTimeoutCause(ctx, manager.config.RoundTimeout, errDrainRoundTimeout)
	defer cancel()
	result, err := manager.Observe(ctx, node)
	if err != nil {
		return nil, err
	}
	return result, manager.Evict(ctx, result)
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
