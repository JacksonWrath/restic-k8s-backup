package kube

import (
	"context"
	"encoding/json"
	"fmt"
	"slices"
	"strings"

	"github.com/daleajackson/restic-k8s-backup/internal/run"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/validation"
)

func validPVClaimRef(ref *corev1.ObjectReference) bool {
	return ref != nil && len(validation.IsDNS1123Label(ref.Namespace)) == 0 &&
		len(validation.IsDNS1123Subdomain(ref.Name)) == 0 && ref.FieldPath == "" &&
		(ref.Kind == "" || ref.Kind == "PersistentVolumeClaim") &&
		(ref.APIVersion == "" || ref.APIVersion == "v1")
}

// BackfillManagedPVNamespaces runs once before explicit cleanup. Cleanup may
// be the first operation after an upgrade, and an interrupted PV/PVC creation
// can leave a prebound PV that normal namespace preparation cannot reuse.
func (c *Client) BackfillManagedPVNamespaces(ctx context.Context, namespaces []string, instance string) error {
	if _, err := StableMetadata(instance); err != nil {
		return err
	}
	selector := stableSelector(instance) + ",!" + run.LabelNamespace
	pvs, err := c.typed.CoreV1().PersistentVolumes().List(ctx, metav1.ListOptions{LabelSelector: selector})
	if err != nil {
		return fmt.Errorf("list managed PVs without a namespace label: %w", err)
	}
	for i := range pvs.Items {
		pv := &pvs.Items[i]
		ref := pv.Spec.ClaimRef
		if !validPVClaimRef(ref) {
			c.logger.Warn("preserving managed PV with missing or invalid claimRef", "pv", pv.Name)
			continue
		}
		if !slices.Contains(namespaces, ref.Namespace) || pv.DeletionTimestamp != nil {
			continue
		}
		if err := validateManagedObject(pv, instance, nil); err != nil {
			return err
		}
		if err := c.ensurePVNamespaceLabel(ctx, pv, ref.Namespace); err != nil {
			return err
		}
	}
	return nil
}

func (c *Client) ensurePVNamespaceLabel(ctx context.Context, pv *corev1.PersistentVolume, namespace string) error {
	if value, found := pv.Labels[run.LabelNamespace]; found {
		if value != namespace {
			return fmt.Errorf("managed PV %s has a conflicting namespace label and was left untouched", pv.Name)
		}
		return nil
	}
	if pv.UID == "" || pv.DeletionTimestamp != nil {
		return fmt.Errorf("refuse to label managed PV %s without a live identity", pv.Name)
	}
	// Test the observed labels to ensure ownership and label absence still
	// hold. A status update alone does not change any of these fields.
	body, err := json.Marshal([]map[string]any{
		{"op": "test", "path": "/metadata/uid", "value": pv.UID},
		{"op": "test", "path": "/metadata/labels", "value": pv.Labels},
		{"op": "test", "path": "/spec/claimRef", "value": pv.Spec.ClaimRef},
		{"op": "add", "path": "/metadata/labels/" + strings.ReplaceAll(run.LabelNamespace, "/", "~1"), "value": namespace},
	})
	if err != nil {
		return fmt.Errorf("encode namespace label patch for PV %s: %w", pv.Name, err)
	}
	updated, err := c.typed.CoreV1().PersistentVolumes().Patch(ctx, pv.Name, types.JSONPatchType, body, metav1.PatchOptions{})
	if err != nil {
		return fmt.Errorf("add namespace label to managed PV %s: %w", pv.Name, err)
	}
	if err := validateManagedObject(updated, pv.Labels[run.LabelInstance], nil); err != nil {
		return fmt.Errorf("verify ownership after namespace label patch: %w", err)
	}
	if updated.UID != pv.UID || updated.Labels[run.LabelNamespace] != namespace ||
		updated.Spec.ClaimRef == nil || *updated.Spec.ClaimRef != *pv.Spec.ClaimRef {
		return fmt.Errorf("unexpected identity, namespace label or claim reference after patching PV %s", pv.Name)
	}
	return nil
}
