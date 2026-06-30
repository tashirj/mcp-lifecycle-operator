/*
Copyright 2026 The Kubernetes Authors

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

package v1alpha1

import (
	"context"
	"fmt"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/util/validation/field"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/builder"
	logf "sigs.k8s.io/controller-runtime/pkg/log"
	"sigs.k8s.io/controller-runtime/pkg/webhook/admission"

	mcpv1alpha1 "github.com/kubernetes-sigs/mcp-lifecycle-operator/api/v1alpha1"
)

var webhookLog = logf.Log.WithName("mcpserver-webhook")

// MCPServerValidator implements admission.Validator[*mcpv1alpha1.MCPServer].
//
// +kubebuilder:webhook:path=/validate-mcp-x-k8s-io-v1alpha1-mcpserver,mutating=false,failurePolicy=fail,sideEffects=None,groups=mcp.x-k8s.io,resources=mcpservers,verbs=create;update,versions=v1alpha1,name=vmcpserver-v1alpha1.kb.io,admissionReviewVersions=v1
type MCPServerValidator struct{}

var _ admission.Validator[*mcpv1alpha1.MCPServer] = &MCPServerValidator{}

// SetupMCPServerWebhookWithManager registers the webhook with the Manager.
func SetupMCPServerWebhookWithManager(mgr ctrl.Manager) error {
	return builder.WebhookManagedBy(mgr, &mcpv1alpha1.MCPServer{}).
		WithValidator(&MCPServerValidator{}).
		Complete()
}

// ValidateCreate validates an MCPServer on creation.
func (v *MCPServerValidator) ValidateCreate(_ context.Context, mcpServer *mcpv1alpha1.MCPServer) (admission.Warnings, error) {
	webhookLog.Info("Validating MCPServer create", "name", mcpServer.Name)
	return nil, validateMCPServer(mcpServer)
}

// ValidateUpdate validates an MCPServer on update.
func (v *MCPServerValidator) ValidateUpdate(_ context.Context, oldMCPServer, newMCPServer *mcpv1alpha1.MCPServer) (admission.Warnings, error) {
	webhookLog.Info("Validating MCPServer update", "name", newMCPServer.Name)

	allErrs := validateMCPServerFields(newMCPServer)

	// Immutability: spec.config.port cannot be changed once set.
	portPath := field.NewPath("spec", "config", "port")
	if oldMCPServer.Spec.Config.Port != 0 && newMCPServer.Spec.Config.Port != oldMCPServer.Spec.Config.Port {
		allErrs = append(allErrs, field.Forbidden(portPath,
			fmt.Sprintf("port is immutable: cannot change from %d to %d; "+
				"delete and recreate the MCPServer to change the port",
				oldMCPServer.Spec.Config.Port, newMCPServer.Spec.Config.Port)))
	}

	if len(allErrs) == 0 {
		return nil, nil
	}
	return nil, apierrors.NewInvalid(newMCPServer.GroupVersionKind().GroupKind(), newMCPServer.Name, allErrs)
}

// ValidateDelete validates an MCPServer on deletion (always allowed).
func (v *MCPServerValidator) ValidateDelete(_ context.Context, mcpServer *mcpv1alpha1.MCPServer) (admission.Warnings, error) {
	webhookLog.Info("Validating MCPServer delete", "name", mcpServer.Name)
	return nil, nil
}

// validateMCPServer runs all validations and returns an aggregated API error.
func validateMCPServer(mcpServer *mcpv1alpha1.MCPServer) error {
	allErrs := validateMCPServerFields(mcpServer)
	if len(allErrs) == 0 {
		return nil
	}
	return apierrors.NewInvalid(mcpServer.GroupVersionKind().GroupKind(), mcpServer.Name, allErrs)
}

// validateMCPServerFields runs all field-level validations and returns the
// accumulated field.Error list. New validation rules belong here.
func validateMCPServerFields(mcpServer *mcpv1alpha1.MCPServer) field.ErrorList {
	var allErrs field.ErrorList
	allErrs = append(allErrs, validateStorageMountPaths(mcpServer)...)
	allErrs = append(allErrs, validateEnvVarNames(mcpServer)...)
	return allErrs
}
