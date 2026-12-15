package controller

import (
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	. "github.com/onsi/gomega"
	corev1 "k8s.io/api/core/v1"
	policyv1 "k8s.io/api/policy/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/utils/ptr"
)

func TestDrainRotatesPastPermanentlyBlockedPods(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		g := NewWithT(t)
		server := newDrainTestServer(drainTestPods(drainTestNode, 60)...)
		server.evict = func(req *http.Request, name string) error {
			if name < "pod-20" {
				return apierrors.NewTooManyRequests("PDB denial", 0)
			}
			return server.removePod(req.Context(), name)
		}
		manager := newTestDrainManager(t, server.roundTrip, defaultDrainConfig(20))
		schedule := newTestSchedule()
		for i, remaining := range []int{60, 40, 20} {
			result, err := manager.DrainOnce(t.Context(), drainTestNode, &schedule, nil, nil)
			g.Expect(err).NotTo(HaveOccurred())
			g.Expect(result.PendingPods).To(HaveLen(remaining))
			g.Expect(result.BlockedPods).To(HaveLen(20))
			g.Expect(result.Attempted).To(Equal(20))
			g.Expect(schedule.cursor.name).To(Equal(fmt.Sprintf("pod-%02d", (i+1)*20-1)))
			// Let the blocked pods become eligible again before the next round.
			time.Sleep(DefaultEvictionRetryDelay)
		}
		result, err := manager.DrainOnce(t.Context(), drainTestNode, &schedule, nil, nil)
		g.Expect(err).NotTo(HaveOccurred())
		g.Expect(result.BlockedPods).To(HaveLen(20))
		g.Expect(schedule.cursor.name).To(Equal("pod-19"), "wrap from a deleted last key")
	})
}

func TestScheduleSkipsCoolingPodsAndFindsNewKeys(t *testing.T) {
	now := time.Now()
	g := NewWithT(t)
	a, b, c, d := newDrainTestPod("a", drainTestNode), newDrainTestPod("b", drainTestNode),
		newDrainTestPod("c", drainTestNode), newDrainTestPod("d", drainTestNode)
	s := newTestSchedule()
	s.cursor = podKeyFor(*b)
	s.attempts[podKeyFor(*a)] = podAttempt{next: now.Add(time.Second), blocked: true}
	s.attempts[podKeyFor(*c)] = podAttempt{next: now.Add(time.Second)}
	pending := []corev1.Pod{*a, *c, *d}
	g.Expect(podNames(s.selectPods(pending, now, 3))).To(Equal([]string{"d"}))
	g.Expect(podNames(s.selectPods(pending, now.Add(time.Second), 3))).To(Equal([]string{"c", "d", "a"}))
	replacement := a.DeepCopy()
	replacement.UID = "new"
	pending = []corev1.Pod{*replacement, *c}
	s.prune(pending)
	g.Expect(s.attempts).NotTo(HaveKey(podKeyFor(*a)))
	g.Expect(podNames(s.selectPods(pending, now, 3))).To(Equal([]string{"a"}))
	g.Expect(s.selectPods([]corev1.Pod{*c}, now, 3)).To(BeEmpty())
}

func TestDrainObservesReplacementAfterUIDConflict(t *testing.T) {
	g := NewWithT(t)
	ctx := t.Context()
	old := newDrainTestPod("pod-00", drainTestNode)
	replacement := old.DeepCopy()
	replacement.UID = "replacement"
	server := newDrainTestServer(old)
	server.evict = func(req *http.Request, name string) error {
		if err := server.removePod(req.Context(), name); err != nil {
			return err
		}
		if _, err := server.pods.CoreV1().Pods(testNamespace).Create(req.Context(), replacement, metav1.CreateOptions{}); err != nil {
			return err
		}
		var eviction policyv1.Eviction
		if err := json.NewDecoder(req.Body).Decode(&eviction); err != nil {
			return err
		}
		if eviction.DeleteOptions != nil && eviction.DeleteOptions.Preconditions != nil &&
			ptr.Deref(eviction.DeleteOptions.Preconditions.UID, "") == old.UID {
			return apierrors.NewConflict(drainPodsResource, name, errors.New("replacement UID differs"))
		}
		t.Error("would evict the replacement without an old UID precondition")
		return server.removePod(req.Context(), name)
	}
	manager := newTestDrainManager(t, server.roundTrip, defaultDrainConfig(1))
	schedule := newTestSchedule()
	result, err := manager.DrainOnce(ctx, drainTestNode, &schedule, nil, nil)
	g.Expect(err).NotTo(HaveOccurred())
	g.Expect(result.InventoryKnown && result.HasEligiblePending).To(BeTrue())
	g.Expect(result.Completed).To(BeFalse())
	g.Expect(result.BlockedPods).To(BeEmpty())
	g.Expect(result.PendingPods).To(HaveLen(1))
	g.Expect(result.PendingPods[0].UID).To(Equal(replacement.UID))
	g.Expect(schedule.attempts).To(BeEmpty())

	server.evict = nil
	// Recreate the scheduler, as after a controller restart.
	fresh := newTestSchedule()
	result, err = manager.DrainOnce(ctx, drainTestNode, &fresh, nil, nil)
	g.Expect(err).NotTo(HaveOccurred())
	g.Expect(result.Completed).To(BeTrue())
}

func TestDrainSchedulesIsolateAndExpireTasks(t *testing.T) {
	var store drainSchedules
	now := time.Now()
	var workers sync.WaitGroup
	for i := range 8 {
		workers.Go(func() {
			name := fmt.Sprintf("node-%d", i)
			uid := types.UID(name)
			key := podKey{name: name}
			for range 20 {
				schedule := store.take(name, uid, "node-uid", now)
				if schedule.cursor != (podKey{}) && schedule.cursor != key {
					t.Errorf("schedule from another task: %+v", schedule)
				}
				schedule.cursor = key
				store.save(name, uid, "node-uid", schedule, now)
			}
		})
	}
	workers.Wait()
	g := NewWithT(t)
	g.Expect(store.take("node-1", "new-cr", "node-uid", now).cursor).To(BeZero())
	g.Expect(store.take("node-2", "node-2", "new-node", now).cursor).To(BeZero())
	store.forget("node-3")
	g.Expect(store.take("node-3", "node-3", "node-uid", now).cursor).To(BeZero())
	g.Expect(store.take("node-4", "node-4", "node-uid", now).cursor.name).To(Equal("node-4"))
	store.take("other", "new", "new", now.Add(time.Hour))
	g.Expect(store.idle).To(BeEmpty())
}
