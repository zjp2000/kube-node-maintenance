package utils

import (
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/client-go/tools/record"
)

const (
	// events reasons
	EventReasonBeginMaintenance   = "BeginMaintenance"
	EventReasonMaintenanceReady   = "MaintenanceReady"
	EventReasonMaintenanceBlocked = "MaintenanceBlocked"
	EventReasonUncordonNode       = "UncordonNode"
	EventReasonRemovedMaintenance = "RemovedMaintenance"

	// events messages
	EventMessageBeginMaintenance   = "Begin a node maintenance"
	EventMessageUncordonNode       = "Uncordon a node"
	EventMessageRemovedMaintenance = "Removed a node maintenance"
)

// NormalEvent will record an event with type Normal and fixed message.
func NormalEvent(recorder record.EventRecorder, object runtime.Object, reason, message string) {
	recorder.Event(object, corev1.EventTypeNormal, reason, message)
}

// WarningEvent will record an event with type Warning and fixed message.
func WarningEvent(recorder record.EventRecorder, object runtime.Object, reason, message string) {
	recorder.Event(object, corev1.EventTypeWarning, reason, message)
}
