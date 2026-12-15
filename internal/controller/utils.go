// Modified for kube-node-maintenance: adapted project imports.
package controller

import (
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/util/wait"
	"k8s.io/client-go/util/retry"

	"github.com/zjp2000/kube-node-maintenance/api/v1beta1"
)

func retryPatchOnConflict(attempt func() error) error {
	var lastErr error
	err := retry.RetryOnConflict(retry.DefaultRetry, func() error {
		lastErr = attempt()
		return lastErr
	})
	// client-go can replace cancellation or a deadline error with the previous Conflict (or nil).
	if wait.Interrupted(lastErr) {
		return lastErr
	}
	return err
}

// ContainsString checks if the string array contains the given string.
func ContainsString(slice []string, s string) bool {
	for _, item := range slice {
		if item == s {
			return true
		}
	}
	return false
}

// RemoveString removes the given string from the string array if exists.
func RemoveString(slice []string, s string) (result []string) {
	for _, item := range slice {
		if item == s {
			continue
		}
		result = append(result, item)
	}
	return result
}

// GetPodRefList returns a list of pod references.
func GetPodRefList(pods []corev1.Pod) (result []v1beta1.PodReference) {
	for _, pod := range pods {
		result = append(result, v1beta1.PodReference{
			Namespace: pod.Namespace,
			Name:      pod.Name,
			UID:       pod.UID,
		})
	}
	return result
}
