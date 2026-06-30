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
	"fmt"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/util/validation"
	"k8s.io/apimachinery/pkg/util/validation/field"

	mcpv1alpha1 "github.com/kubernetes-sigs/mcp-lifecycle-operator/api/v1alpha1"
)

// validateStorageMountPaths validates that no two storage mounts share the same path.
//
// The CRD uses +listType=map / +listMapKey=path which enforces uniqueness at the
// Kubernetes strategic-merge-patch level, but that protection only applies when the
// storage field itself is patched (not on a full replace PUT). The webhook closes
// the gap by re-checking on every admission request.
func validateStorageMountPaths(mcpServer *mcpv1alpha1.MCPServer) field.ErrorList {
	var allErrs field.ErrorList
	storagePath := field.NewPath("spec", "config", "storage")

	seen := make(map[string]int, len(mcpServer.Spec.Config.Storage))
	for i, mount := range mcpServer.Spec.Config.Storage {
		if prev, ok := seen[mount.Path]; ok {
			allErrs = append(allErrs, field.Invalid(
				storagePath.Index(i).Child("path"),
				mount.Path,
				fmt.Sprintf("duplicate mount path: already used by storage[%d]", prev),
			))
		} else {
			seen[mount.Path] = i
		}
	}
	return allErrs
}

// validateEnvVarNames validates that every environment variable has a non-empty,
// valid C_IDENTIFIER name. The CEL rule on ServerConfig only enforces non-empty
// argument strings; it does not validate env var name format.
func validateEnvVarNames(mcpServer *mcpv1alpha1.MCPServer) field.ErrorList {
	var allErrs field.ErrorList
	envPath := field.NewPath("spec", "config", "env")

	for i, envVar := range mcpServer.Spec.Config.Env {
		if envVar.Name == "" {
			allErrs = append(allErrs, field.Required(
				envPath.Index(i).Child("name"),
				"env var name must not be empty",
			))
			continue
		}
		if errs := validation.IsCIdentifier(envVar.Name); len(errs) > 0 {
			allErrs = append(allErrs, field.Invalid(
				envPath.Index(i).Child("name"),
				envVar.Name,
				fmt.Sprintf("invalid env var name: %s", errs[0]),
			))
		}
		// A valueFrom must not be combined with a literal value.
		if envVar.ValueFrom != nil && envVar.Value != "" {
			allErrs = append(allErrs, field.Invalid(
				envPath.Index(i),
				envVar.Name,
				"may not set both value and valueFrom",
			))
		}
		// At most one source in valueFrom.
		if envVar.ValueFrom != nil {
			allErrs = append(allErrs, validateEnvVarSource(envPath.Index(i), envVar)...)
		}
	}
	return allErrs
}

// validateEnvVarSource checks that an EnvVarSource specifies exactly one source.
func validateEnvVarSource(fldPath *field.Path, envVar corev1.EnvVar) field.ErrorList {
	var allErrs field.ErrorList
	vf := envVar.ValueFrom
	sources := 0
	if vf.FieldRef != nil {
		sources++
	}
	if vf.ResourceFieldRef != nil {
		sources++
	}
	if vf.ConfigMapKeyRef != nil {
		sources++
	}
	if vf.SecretKeyRef != nil {
		sources++
	}
	if sources > 1 {
		allErrs = append(allErrs, field.Invalid(
			fldPath.Child("valueFrom"),
			envVar.Name,
			"at most one of: fieldRef, resourceFieldRef, configMapKeyRef, secretKeyRef may be set",
		))
	}
	return allErrs
}
