/*
Copyright 2021.

Modified for kube-node-maintenance: adapted scheme registration and removed Operator SDK markers.

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

package v1beta1

import (
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
)

// EDIT THIS FILE!  THIS IS SCAFFOLDING FOR YOU TO OWN!
// NOTE: json tags are required.  Any new fields you add must have json tags for the fields to be serialized.

const (
	// NodeMaintenanceFinalizer is a finalizer for a NodeMaintenance CR deletion
	NodeMaintenanceFinalizer string = "foregroundDeleteNodeMaintenance"
)

// NodeMaintenanceReadyCondition indicates whether the node currently meets the maintenance goal.
const NodeMaintenanceReadyCondition = "Ready"

// SchedulingState records the node's scheduling state before maintenance.
// +kubebuilder:validation:Enum=Cordoned;Uncordoned
type SchedulingState string

const (
	SchedulingCordoned   SchedulingState = "Cordoned"
	SchedulingUncordoned SchedulingState = "Uncordoned"
)

// NodeMaintenanceSpec defines the desired state of NodeMaintenance
type NodeMaintenanceSpec struct {
	// INSERT ADDITIONAL SPEC FIELDS - desired state of cluster
	// Important: Run "make" to regenerate code after modifying this file

	// NodeName identifies the target node.
	// It must equal metadata.name and is immutable.
	// +kubebuilder:validation:MinLength=1
	NodeName string `json:"nodeName"`
	// Reason for maintenance
	Reason string `json:"reason,omitempty"`
}

type PodReference struct {
	// +kubebuilder:validation:MinLength=1
	Namespace string `json:"namespace"`
	// +kubebuilder:validation:MinLength=1
	Name string `json:"name"`
	// UID identifies the observed object. It may be absent in status written by older controllers.
	UID types.UID `json:"uid,omitempty"`
}

// NodeMaintenanceStatus defines the observed state of NodeMaintenance
type NodeMaintenanceStatus struct {
	// OriginalScheduling records the node's scheduling state before maintenance.
	// An empty value means the snapshot has not been persisted and this
	// maintenance request has not modified the node. Once set, it is not changed.
	OriginalScheduling SchedulingState `json:"originalScheduling,omitempty"`

	// PendingEvictions contains evictable pods that have not entered deletion.
	// +listType=map
	// +listMapKey=namespace
	// +listMapKey=name
	PendingEvictions []PodReference `json:"pendingEvictions,omitempty"`

	// TerminatingPods contains evictable pods that are being deleted but still exist.
	// +listType=map
	// +listMapKey=namespace
	// +listMapKey=name
	TerminatingPods []PodReference `json:"terminatingPods,omitempty"`

	// BlockedEvictions is the subset of pending pods whose latest eviction was explicitly rejected.
	// +listType=map
	// +listMapKey=namespace
	// +listMapKey=name
	BlockedEvictions []PodReference `json:"blockedEvictions,omitempty"`

	// Conditions represent the observed state of NodeMaintenance.
	// +listType=map
	// +listMapKey=type
	Conditions []metav1.Condition `json:"conditions,omitempty"`
}

//+kubebuilder:object:root=true
//+kubebuilder:subresource:status
//+kubebuilder:resource:scope=Cluster,shortName=nm
//+kubebuilder:printcolumn:name="Ready",type=string,JSONPath=".status.conditions[?(@.type==\"Ready\")].status"
//+kubebuilder:printcolumn:name="Reason",type=string,JSONPath=".status.conditions[?(@.type==\"Ready\")].reason"

// NodeMaintenance requests maintenance for a node with the same name.
type NodeMaintenance struct {
	metav1.TypeMeta   `json:",inline"`
	metav1.ObjectMeta `json:"metadata,omitempty"`

	Spec   NodeMaintenanceSpec   `json:"spec,omitempty"`
	Status NodeMaintenanceStatus `json:"status,omitempty"`
}

//+kubebuilder:object:root=true

// NodeMaintenanceList contains a list of NodeMaintenance
type NodeMaintenanceList struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitempty"`
	Items           []NodeMaintenance `json:"items"`
}

func init() {
	SchemeBuilder.Register(func(scheme *runtime.Scheme) error {
		scheme.AddKnownTypes(SchemeGroupVersion, &NodeMaintenance{}, &NodeMaintenanceList{})
		return nil
	})
}
