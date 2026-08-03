package kube

import (
	"context"
	"fmt"

	"github.com/daleajackson/restic-k8s-backup/internal/pipeline"
	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
)

// PipelineResourceDescription contains only the durable metadata and immutable
// workflow facts reconstruction needs. Raw typed and dynamic Kubernetes
// objects remain private to the facade.
type PipelineResourceDescription struct {
	Kind              pipeline.ResourceKind
	Name              string
	Namespace         string
	Deleting          bool
	Metadata          PipelineMetadataDescription
	SnapshotSourcePVC string
	PVCDataSource     *ObjectReferenceDescription
	PVCDataSourceRef  *ObjectReferenceDescription
	Runner            *RunnerDescription
	ValidationIssues  []string
}

type PipelineMetadataDescription struct {
	SourcePVC         string
	PipelineID        string
	Operation         pipeline.Operation
	Stage             pipeline.Stage
	SnapshotName      string
	ClonePVCName      string
	RestorePVCName    string
	ResticSnapshotID  string
	RestoreRequest    string
	RepositoryRequest string
	RepositoryImage   string
	RepositoryScope   string
}

type ObjectReferenceDescription struct {
	APIGroup     string
	APIGroupSet  bool
	Kind         string
	Name         string
	Namespace    string
	NamespaceSet bool
}

type RunnerDescription struct {
	Complete              bool
	Succeeded             bool
	BackoffLimit          *int32
	RestartPolicy         corev1.RestartPolicy
	InitContainers        int
	ContainerCount        int
	Name                  string
	Image                 string
	Command               []string
	Args                  []string
	Environment           []EnvironmentDescription
	HasEnvironmentSources bool
	PVCVolumes            []PVCVolumeDescription
	VolumeMounts          []VolumeMountDescription
}

type EnvironmentDescription struct {
	Name             string
	Value            string
	SecretKeyRefName string
	SecretKeyRefKey  string
	FromSecretKey    bool
	OtherValueSource bool
	FieldRef         bool
	FieldPath        string
}

type PVCVolumeDescription struct {
	Name      string
	ClaimName string
	ReadOnly  bool
}

type VolumeMountDescription struct {
	Name      string
	MountPath string
	ReadOnly  bool
}

// DiscoverPipelineResources lists and describes all candidate resources for a
// source selector. API failures are returned; incompatible object contracts
// are retained as validation issues so reconstruction can report
// NeedsAttention without adopting or mutating the objects.
func (c *Client) DiscoverPipelineResources(ctx context.Context, namespace, selector string) ([]PipelineResourceDescription, error) {
	jobs, err := c.typed.BatchV1().Jobs(namespace).List(ctx, metav1.ListOptions{LabelSelector: selector})
	if err != nil {
		return nil, fmt.Errorf("list pipeline Jobs: %w", err)
	}
	claims, err := c.typed.CoreV1().PersistentVolumeClaims(namespace).List(ctx, metav1.ListOptions{LabelSelector: selector})
	if err != nil {
		return nil, fmt.Errorf("list pipeline PVCs: %w", err)
	}
	if c.dynamic == nil {
		return nil, fmt.Errorf("dynamic Kubernetes client is required for VolumeSnapshots")
	}
	snapshots, err := c.dynamic.Resource(volumeSnapshotGVR).Namespace(namespace).List(ctx, metav1.ListOptions{LabelSelector: selector})
	if err != nil {
		return nil, fmt.Errorf("list pipeline VolumeSnapshots: %w", err)
	}

	resources := make([]PipelineResourceDescription, 0, len(jobs.Items)+len(claims.Items)+len(snapshots.Items))
	credentialIssue := ""
	if len(jobs.Items) > 0 {
		credentialIssue, err = c.runnerCredentialIssue(ctx, namespace)
		if err != nil {
			return nil, err
		}
	}
	for i := range jobs.Items {
		resources = append(resources, describeJob(&jobs.Items[i], credentialIssue))
	}
	for i := range claims.Items {
		resources = append(resources, describePVC(&claims.Items[i]))
	}
	for i := range snapshots.Items {
		resources = append(resources, describeSnapshot(&snapshots.Items[i]))
	}
	return resources, nil
}

// DiscoverActiveRunnerJobs inventories every non-terminal managed runner and
// every terminal retention runner in a namespace before source-PVC selection.
// Terminal retention evidence remains visible even for a disabled PVC so its
// durable result can be projected before cleanup.
func (c *Client) DiscoverActiveRunnerJobs(ctx context.Context, namespace string) ([]PipelineResourceDescription, error) {
	jobs, err := c.typed.BatchV1().Jobs(namespace).List(ctx, metav1.ListOptions{
		LabelSelector: LabelManagedBy + "=" + ManagedByValue,
	})
	if err != nil {
		return nil, fmt.Errorf("list active runner Jobs: %w", err)
	}

	active := make([]*batchv1.Job, 0, len(jobs.Items))
	for index := range jobs.Items {
		job := &jobs.Items[index]
		complete, _ := JobCompletion(job.Status)
		if !complete || job.Labels[LabelStage] == string(pipeline.StageRetention) {
			active = append(active, job)
		}
	}
	if len(active) == 0 {
		return nil, nil
	}

	credentialIssue, err := c.runnerCredentialIssue(ctx, namespace)
	if err != nil {
		return nil, err
	}
	descriptions := make([]PipelineResourceDescription, 0, len(active))
	for _, job := range active {
		description := describeJob(job, credentialIssue)
		if job.UID == "" {
			description.ValidationIssues = append(description.ValidationIssues, "active runner Job has no UID")
		}
		descriptions = append(descriptions, description)
	}
	return descriptions, nil
}

func describeJob(job *batchv1.Job, credentialIssue string) PipelineResourceDescription {
	metadata, issues := describePipelineMetadata(job)
	if credentialIssue != "" {
		issues = append(issues, credentialIssue)
	}
	for _, key := range []string{
		LabelManagedBy, LabelSourcePVC, LabelPipelineID, LabelOperation, LabelStage,
		LabelSnapshotName, LabelClonePVCName, LabelRestorePVCName, LabelResticSnapshotID,
	} {
		if actual, expected := job.Spec.Template.Labels[key], job.Labels[key]; actual != expected {
			issues = append(issues, fmt.Sprintf("Pod template label %s=%q, expected Job label value %q", key, actual, expected))
		}
	}
	if isRepositoryStateStage(metadata.Stage) {
		for _, key := range []string{AnnotationRepositoryStateInput, AnnotationRepositoryStateImage} {
			if actual, expected := job.Spec.Template.Annotations[key], job.Annotations[key]; actual != expected {
				issues = append(issues, fmt.Sprintf("Pod template annotation %s=%q, expected Job annotation value %q", key, actual, expected))
			}
		}
	}
	if metadata.Stage == pipeline.StageRestore {
		if actual, expected := job.Spec.Template.Annotations[AnnotationRestoreRequest], job.Annotations[AnnotationRestoreRequest]; actual != expected {
			issues = append(issues, fmt.Sprintf("Pod template annotation %s=%q, expected Job annotation value %q", AnnotationRestoreRequest, actual, expected))
		}
	}

	complete, succeeded := JobCompletion(job.Status)
	runner := &RunnerDescription{
		Complete:       complete,
		Succeeded:      succeeded,
		RestartPolicy:  job.Spec.Template.Spec.RestartPolicy,
		InitContainers: len(job.Spec.Template.Spec.InitContainers),
		ContainerCount: len(job.Spec.Template.Spec.Containers),
	}
	if job.Spec.BackoffLimit != nil {
		value := *job.Spec.BackoffLimit
		runner.BackoffLimit = &value
	}
	volumes := make([]PVCVolumeDescription, 0)
	for _, volume := range job.Spec.Template.Spec.Volumes {
		if volume.PersistentVolumeClaim == nil {
			continue
		}
		volumes = append(volumes, PVCVolumeDescription{
			Name: volume.Name, ClaimName: volume.PersistentVolumeClaim.ClaimName,
			ReadOnly: volume.PersistentVolumeClaim.ReadOnly,
		})
	}
	if len(job.Spec.Template.Spec.Containers) == 1 {
		container := job.Spec.Template.Spec.Containers[0]
		runner.Name = container.Name
		runner.Image = container.Image
		runner.Command = append([]string(nil), container.Command...)
		runner.Args = append([]string(nil), container.Args...)
		runner.PVCVolumes = append([]PVCVolumeDescription(nil), volumes...)
		runner.HasEnvironmentSources = len(container.EnvFrom) > 0
		for _, environment := range container.Env {
			described := EnvironmentDescription{Name: environment.Name, Value: environment.Value}
			if environment.ValueFrom != nil && environment.ValueFrom.SecretKeyRef != nil {
				described.FromSecretKey = true
				described.SecretKeyRefName = environment.ValueFrom.SecretKeyRef.Name
				described.SecretKeyRefKey = environment.ValueFrom.SecretKeyRef.Key
			}
			if environment.ValueFrom != nil && environment.ValueFrom.SecretKeyRef == nil {
				if environment.ValueFrom.FieldRef != nil {
					described.FieldRef = true
					described.FieldPath = environment.ValueFrom.FieldRef.FieldPath
				} else {
					described.OtherValueSource = true
				}
			}
			runner.Environment = append(runner.Environment, described)
		}
		for _, mount := range container.VolumeMounts {
			runner.VolumeMounts = append(runner.VolumeMounts, VolumeMountDescription{
				Name: mount.Name, MountPath: mount.MountPath, ReadOnly: mount.ReadOnly,
			})
		}
	}

	return PipelineResourceDescription{
		Kind: pipeline.ResourceJob, Name: job.Name, Namespace: job.Namespace, Deleting: job.DeletionTimestamp != nil,
		Metadata: metadata, Runner: runner, ValidationIssues: issues,
	}
}

func describePVC(pvc *corev1.PersistentVolumeClaim) PipelineResourceDescription {
	metadata, issues := describePipelineMetadata(pvc)
	return PipelineResourceDescription{
		Kind:             pipeline.ResourcePVC,
		Name:             pvc.Name,
		Namespace:        pvc.Namespace,
		Deleting:         pvc.DeletionTimestamp != nil,
		Metadata:         metadata,
		PVCDataSource:    describeLocalObjectReference(pvc.Spec.DataSource),
		PVCDataSourceRef: describeObjectReference(pvc.Spec.DataSourceRef),
		ValidationIssues: issues,
	}
}

func describeSnapshot(snapshot *unstructured.Unstructured) PipelineResourceDescription {
	metadata, issues := describePipelineMetadata(snapshot)
	sourcePVC, found, err := unstructured.NestedString(snapshot.Object, "spec", "source", "persistentVolumeClaimName")
	if err != nil {
		issues = append(issues, fmt.Sprintf("read VolumeSnapshot source PVC: %v", err))
	} else if !found || sourcePVC == "" {
		issues = append(issues, "VolumeSnapshot spec.source.persistentVolumeClaimName is required")
	}
	return PipelineResourceDescription{
		Kind:              pipeline.ResourceSnapshot,
		Name:              snapshot.GetName(),
		Namespace:         snapshot.GetNamespace(),
		Deleting:          snapshot.GetDeletionTimestamp() != nil,
		Metadata:          metadata,
		SnapshotSourcePVC: sourcePVC,
		ValidationIssues:  issues,
	}
}

func describePipelineMetadata(object metav1.Object) (PipelineMetadataDescription, []string) {
	labels := object.GetLabels()
	annotations := object.GetAnnotations()
	issues := make([]string, 0)
	if labels[LabelManagedBy] != ManagedByValue {
		issues = append(issues, fmt.Sprintf("managed-by label is %q, expected %q", labels[LabelManagedBy], ManagedByValue))
	}

	sourcePVC, sourceIssues := describeRelationship(labels, annotations, LabelSourcePVC, AnnotationSourcePVC)
	snapshotName, snapshotIssues := describeRelationship(labels, annotations, LabelSnapshotName, AnnotationSnapshotName)
	clonePVCName, cloneIssues := describeRelationship(labels, annotations, LabelClonePVCName, AnnotationClonePVCName)
	restorePVCName, restoreIssues := describeRelationship(labels, annotations, LabelRestorePVCName, AnnotationRestorePVCName)
	resticSnapshotID, resticIssues := describeRelationship(labels, annotations, LabelResticSnapshotID, AnnotationResticSnapshotID)
	issues = append(issues, sourceIssues...)
	issues = append(issues, snapshotIssues...)
	issues = append(issues, cloneIssues...)
	issues = append(issues, restoreIssues...)
	issues = append(issues, resticIssues...)

	return PipelineMetadataDescription{
		SourcePVC: sourcePVC, PipelineID: labels[LabelPipelineID],
		Operation: pipeline.Operation(labels[LabelOperation]), Stage: pipeline.Stage(labels[LabelStage]),
		SnapshotName: snapshotName, ClonePVCName: clonePVCName,
		RestorePVCName: restorePVCName, ResticSnapshotID: resticSnapshotID,
		RestoreRequest:    annotations[AnnotationRestoreRequest],
		RepositoryRequest: annotations[AnnotationRepositoryStateInput],
		RepositoryImage:   annotations[AnnotationRepositoryStateImage],
		RepositoryScope:   annotations[AnnotationRepositoryScope],
	}, issues
}

func isRepositoryStateStage(stage pipeline.Stage) bool {
	switch stage {
	case pipeline.StageRepositoryInspect, pipeline.StageRepositoryInit, pipeline.StageRepositoryCommit, pipeline.StageRepositoryRestoreResolve, pipeline.StageRepositoryRestoreValidate, pipeline.StageRetention:
		return true
	default:
		return false
	}
}

func describeRelationship(labels, annotations map[string]string, labelKey, annotationKey string) (string, []string) {
	labelValue := labels[labelKey]
	annotationValue := annotations[annotationKey]
	if annotationValue == "" {
		return labelValue, nil
	}
	if labelValue != SafeLabelValue(annotationValue) {
		return annotationValue, []string{fmt.Sprintf("metadata relationship %s=%q disagrees with %s=%q", labelKey, labelValue, annotationKey, annotationValue)}
	}
	return annotationValue, nil
}

func describeLocalObjectReference(reference *corev1.TypedLocalObjectReference) *ObjectReferenceDescription {
	if reference == nil {
		return nil
	}
	description := &ObjectReferenceDescription{Kind: reference.Kind, Name: reference.Name}
	if reference.APIGroup != nil {
		description.APIGroup = *reference.APIGroup
		description.APIGroupSet = true
	}
	return description
}

func describeObjectReference(reference *corev1.TypedObjectReference) *ObjectReferenceDescription {
	if reference == nil {
		return nil
	}
	description := &ObjectReferenceDescription{Kind: reference.Kind, Name: reference.Name}
	if reference.APIGroup != nil {
		description.APIGroup = *reference.APIGroup
		description.APIGroupSet = true
	}
	if reference.Namespace != nil {
		description.Namespace = *reference.Namespace
		description.NamespaceSet = true
	}
	return description
}

func (c *Client) runnerCredentialIssue(ctx context.Context, namespace string) (string, error) {
	secret, err := c.typed.CoreV1().Secrets(namespace).Get(ctx, RunnerCredentialSecretName, metav1.GetOptions{})
	if apierrors.IsNotFound(err) {
		return fmt.Sprintf("runner credential Secret %s/%s does not exist", namespace, RunnerCredentialSecretName), nil
	}
	if err != nil {
		return "", fmt.Errorf("inspect runner credential Secret %s/%s: %w", namespace, RunnerCredentialSecretName, err)
	}
	if err := validateOwnership(secret, ManagedOwnership(pipeline.StageCredentials)); err != nil {
		return fmt.Sprintf("runner credential Secret %s/%s is incompatible: %v", namespace, RunnerCredentialSecretName, err), nil
	}
	if secret.Type != corev1.SecretTypeOpaque {
		return fmt.Sprintf("runner credential Secret %s/%s has incompatible type %q", namespace, RunnerCredentialSecretName, secret.Type), nil
	}
	if value, found := secret.Data[RunnerCredentialSecretKey]; !found || len(value) == 0 {
		return fmt.Sprintf("runner credential Secret %s/%s is missing non-empty key %q", namespace, RunnerCredentialSecretName, RunnerCredentialSecretKey), nil
	}
	return "", nil
}
