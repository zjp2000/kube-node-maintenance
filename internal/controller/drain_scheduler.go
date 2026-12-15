package controller

import (
	"cmp"
	"slices"
	"sync"
	"time"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/types"
)

type podKey struct {
	namespace, name string
	uid             types.UID
}

func podKeyFor(pod corev1.Pod) podKey {
	return podKey{pod.Namespace, pod.Name, pod.UID}
}

func (k podKey) compare(other podKey) int {
	return cmp.Or(cmp.Compare(k.namespace, other.namespace), cmp.Compare(k.name, other.name), cmp.Compare(k.uid, other.uid))
}

type podAttempt struct {
	next    time.Time
	blocked bool
	err     error
}

type drainSchedule struct {
	cursor   podKey
	attempts map[podKey]podAttempt
}

func (s *drainSchedule) prune(pending []corev1.Pod) {
	// Both the inventory and the cursor use the same order even if the cursor's pod is gone.
	for key := range s.attempts {
		if _, found := slices.BinarySearchFunc(pending, key, func(pod corev1.Pod, key podKey) int {
			return podKeyFor(pod).compare(key)
		}); !found {
			delete(s.attempts, key)
		}
	}
	if len(pending) == 0 {
		s.cursor = podKey{}
	}
}

func (s *drainSchedule) selectPods(pending []corev1.Pod, now time.Time, limit int) []corev1.Pod {
	start, found := slices.BinarySearchFunc(pending, s.cursor, func(pod corev1.Pod, key podKey) int {
		return podKeyFor(pod).compare(key)
	})
	if found {
		start++
	}
	selected := make([]corev1.Pod, 0, min(limit, len(pending)))
	for offset := 0; offset < len(pending) && len(selected) < limit; offset++ {
		pod := pending[(start+offset)%len(pending)]
		if !s.attempts[podKeyFor(pod)].next.After(now) {
			selected = append(selected, pod)
		}
	}
	return selected
}

type drainScheduleEntry struct {
	maintenanceUID, nodeUID types.UID
	expires                 time.Time
	schedule                drainSchedule
}

// The workqueue serializes each name: a round owns its schedule until it returns it.
// The lock only protects idle schedules, never API calls.
type drainSchedules struct {
	mu        sync.Mutex
	idle      map[string]drainScheduleEntry
	nextSweep time.Time
}

func (s *drainSchedules) take(name string, maintenanceUID, nodeUID types.UID, now time.Time) drainSchedule {
	s.mu.Lock()
	defer s.mu.Unlock()
	if !now.Before(s.nextSweep) {
		for key, entry := range s.idle {
			if !now.Before(entry.expires) {
				delete(s.idle, key)
			}
		}
		s.nextSweep = now.Add(time.Minute)
	}
	entry := s.idle[name]
	delete(s.idle, name)
	if entry.maintenanceUID == maintenanceUID && entry.nodeUID == nodeUID && now.Before(entry.expires) {
		return entry.schedule
	}
	return drainSchedule{attempts: make(map[podKey]podAttempt)}
}

func (s *drainSchedules) save(name string, maintenanceUID, nodeUID types.UID, schedule drainSchedule, now time.Time) {
	if schedule.cursor == (podKey{}) {
		return
	}
	// Expire orphaned schedules without cutting short any server-advised cooldown.
	last := now
	for _, attempt := range schedule.attempts {
		if attempt.next.After(last) {
			last = attempt.next
		}
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.idle == nil {
		s.idle = make(map[string]drainScheduleEntry)
	}
	s.idle[name] = drainScheduleEntry{maintenanceUID, nodeUID, last.Add(time.Hour), schedule}
}

func (s *drainSchedules) forget(name string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	delete(s.idle, name)
}
