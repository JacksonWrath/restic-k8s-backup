package kube

import (
	"context"
	"encoding/json"
	"fmt"
	"time"

	"github.com/daleajackson/restic-k8s-backup/internal/repository"
	"github.com/daleajackson/restic-k8s-backup/internal/run"
	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	apiequality "k8s.io/apimachinery/pkg/api/equality"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
)

type ManagedInspection struct {
	Job       *batchv1.Job
	Identity  ManagedIdentity
	Terminal  bool
	Succeeded bool
}

// hasInspectionShape is intentionally structural: neither a resource-kind
// label nor an inspect operation exists. An ephemeral Job with only the NFS
// volume must be a complete inspection Job or is an unsafe ambiguity.
func hasInspectionShape(job *batchv1.Job) (bool, error) {
	if len(job.Spec.Template.Spec.Volumes) != 1 {
		return false, nil
	}
	volume := job.Spec.Template.Spec.Volumes[0]
	if volume.Name != NFSVolumeName {
		return false, nil
	}
	if volume.PersistentVolumeClaim == nil || !volume.PersistentVolumeClaim.ReadOnly {
		return false, fmt.Errorf("NFS-only Job must mount its repository claim read-only")
	}
	if len(job.Spec.Template.Spec.Containers) != 1 {
		return false, fmt.Errorf("NFS-only Job must have exactly one container")
	}
	container := job.Spec.Template.Spec.Containers[0]
	if container.Name != WorkerContainerName || len(container.Args) != 1 || container.Args[0] != "inspect" || len(container.VolumeMounts) != 1 {
		return false, fmt.Errorf("NFS-only Job does not have the inspection worker contract")
	}
	mount := container.VolumeMounts[0]
	if mount.Name != NFSVolumeName || mount.MountPath != NFSMountPath || !mount.ReadOnly || container.TerminationMessagePath != run.TerminationLogPath {
		return false, fmt.Errorf("NFS-only Job does not have the inspection mount or termination contract")
	}
	if job.Spec.BackoffLimit == nil || *job.Spec.BackoffLimit != 0 || job.Spec.ActiveDeadlineSeconds == nil || *job.Spec.ActiveDeadlineSeconds <= 0 || job.Spec.Template.Spec.RestartPolicy != corev1.RestartPolicyNever {
		return false, fmt.Errorf("inspection Job does not have the required lifecycle contract")
	}
	return true, nil
}

// InspectionJobSpec deliberately has no source, clone, verification, or
// restore-target claim field. Its NFS mount is always read-only.
type InspectionJobSpec struct {
	JobUID               types.UID
	PodUID               types.UID
	Name                 string
	Namespace            string
	Identity             ManagedIdentity
	Request              repository.InspectionRequest
	Image                string
	Args                 []string
	Env                  []corev1.EnvVar
	ActiveDeadline       time.Duration
	CredentialSecretName string
	CredentialSecretKey  string
	NFSClaimName         string
}

func (spec InspectionJobSpec) validate() error {
	if spec.Name == "" || spec.Namespace == "" || spec.Image == "" {
		return fmt.Errorf("inspection name, namespace, and image are required")
	}
	if spec.ActiveDeadline <= 0 {
		return fmt.Errorf("inspection active deadline must be positive")
	}
	if err := spec.Request.Validate(); err != nil {
		return err
	}
	if err := spec.Identity.RunID.Validate(); err != nil {
		return err
	}
	if spec.Identity.RunID != spec.Request.RunID || spec.Identity.Operation != spec.Request.Operation || spec.Identity.SourcePVC != spec.Request.Repository.PVC {
		return fmt.Errorf("inspection Job identity does not match inspection request")
	}
	if _, err := spec.Identity.metadata(); err != nil {
		return err
	}
	if len(spec.Args) != 1 || spec.Args[0] != "inspect" {
		return fmt.Errorf("inspection worker requires exactly the inspect argument")
	}
	request, err := json.Marshal(spec.Request)
	if err != nil {
		return fmt.Errorf("marshal inspection request: %w", err)
	}
	seen := make(map[string]corev1.EnvVar, len(spec.Env))
	for _, value := range spec.Env {
		if _, exists := seen[value.Name]; exists {
			return fmt.Errorf("duplicate inspection environment variable %q", value.Name)
		}
		seen[value.Name] = value
		if value.Name == "RESTIC_PASSWORD" {
			return fmt.Errorf("RESTIC_PASSWORD is reserved for the managed credential Secret")
		}
	}
	if value, found := seen["RESTIC_INSPECTION_REQUEST"]; !found || value.Value != string(request) || value.ValueFrom != nil {
		return fmt.Errorf("inspection environment must contain the exact RESTIC_INSPECTION_REQUEST")
	}
	if value, found := seen["RESTIC_INSPECTION_MOUNT_ROOT"]; !found || value.Value != NFSMountPath || value.ValueFrom != nil {
		return fmt.Errorf("inspection environment must contain RESTIC_INSPECTION_MOUNT_ROOT=%q", NFSMountPath)
	}
	if len(seen) != 2 {
		return fmt.Errorf("inspection environment has unexpected variables")
	}
	return nil
}

// BuildInspectionJob creates the read-only preflight Job. It is intentionally
// separate from BuildWorkerJob so future source/target mount additions fail at
// compile time rather than becoming an optional worker volume.
func BuildInspectionJob(spec InspectionJobSpec) (*batchv1.Job, error) {
	if err := spec.validate(); err != nil {
		return nil, err
	}
	metadata, err := spec.Identity.metadata()
	if err != nil {
		return nil, err
	}
	credentialName := spec.CredentialSecretName
	if credentialName == "" {
		credentialName = ManagedCredentialSecretName
	}
	credentialKey := spec.CredentialSecretKey
	if credentialKey == "" {
		credentialKey = ManagedCredentialSecretKey
	}
	nfsClaim := spec.NFSClaimName
	if nfsClaim == "" {
		nfsClaim = ManagedNFSClaimName
	}
	if credentialName == "" || credentialKey == "" || nfsClaim == "" {
		return nil, fmt.Errorf("inspection credential and NFS claim references are required")
	}
	seconds := int64((spec.ActiveDeadline + time.Second - 1) / time.Second)
	backoff := int32(0)
	env := append([]corev1.EnvVar(nil), spec.Env...)
	env = append(env, corev1.EnvVar{Name: "RESTIC_PASSWORD", ValueFrom: &corev1.EnvVarSource{SecretKeyRef: &corev1.SecretKeySelector{LocalObjectReference: corev1.LocalObjectReference{Name: credentialName}, Key: credentialKey}}})
	volumes := []corev1.Volume{{Name: NFSVolumeName, VolumeSource: corev1.VolumeSource{PersistentVolumeClaim: &corev1.PersistentVolumeClaimVolumeSource{ClaimName: nfsClaim, ReadOnly: true}}}}
	mounts := []corev1.VolumeMount{{Name: NFSVolumeName, MountPath: NFSMountPath, ReadOnly: true}}
	return &batchv1.Job{ObjectMeta: metadata.objectMeta(spec.Name, spec.Namespace), Spec: batchv1.JobSpec{
		BackoffLimit: &backoff, ActiveDeadlineSeconds: &seconds,
		Template: corev1.PodTemplateSpec{ObjectMeta: metav1.ObjectMeta{Labels: copyManagedLabels(metadata.Labels)}, Spec: corev1.PodSpec{
			RestartPolicy: corev1.RestartPolicyNever, Volumes: volumes,
			Containers: []corev1.Container{{Name: WorkerContainerName, Image: spec.Image, ImagePullPolicy: corev1.PullIfNotPresent, Args: append([]string(nil), spec.Args...), Env: env, VolumeMounts: mounts, TerminationMessagePath: run.TerminationLogPath, TerminationMessagePolicy: corev1.TerminationMessageFallbackToLogsOnError}},
		}},
	}}, nil
}

func (c *Client) CreateInspectionJob(ctx context.Context, spec InspectionJobSpec) (*batchv1.Job, error) {
	expected, err := BuildInspectionJob(spec)
	if err != nil {
		return nil, err
	}
	jobs := c.typed.BatchV1().Jobs(spec.Namespace)
	created, err := jobs.Create(ctx, expected, metav1.CreateOptions{})
	if err == nil {
		return created, nil
	}
	if !apierrors.IsAlreadyExists(err) {
		return nil, &createError{fmt.Errorf("create inspection Job %s/%s: %w", spec.Namespace, spec.Name, err)}
	}
	existing, err := jobs.Get(ctx, spec.Name, metav1.GetOptions{})
	if err != nil {
		return nil, fmt.Errorf("get existing inspection Job %s/%s: %w", spec.Namespace, spec.Name, err)
	}
	if err := validateManagedObject(existing, spec.Identity.Instance, &spec.Identity); err != nil {
		return nil, fmt.Errorf("inspection Job collision %s/%s was left untouched: %w", spec.Namespace, spec.Name, err)
	}
	if err := validateInspectionJobCompatibility(existing, expected); err != nil {
		return nil, fmt.Errorf("managed inspection Job %s/%s has incompatible immutable configuration and was left untouched: %w", spec.Namespace, spec.Name, err)
	}
	return existing, nil
}

// ObserveInspectionJob reattaches only to an exact immutable inspection Job
// specification and its sole exact-UID Pod. Matching labels alone cannot
// distinguish a replacement Job with the same name.
func (c *Client) ObserveInspectionJob(ctx context.Context, spec InspectionJobSpec) (ManagedInspection, *corev1.Pod, error) {
	expected, err := BuildInspectionJob(spec)
	if err != nil {
		return ManagedInspection{}, nil, err
	}
	job, err := c.typed.BatchV1().Jobs(spec.Namespace).Get(ctx, spec.Name, metav1.GetOptions{})
	if err != nil {
		return ManagedInspection{}, nil, fmt.Errorf("get inspection Job %s/%s: %w", spec.Namespace, spec.Name, err)
	}
	if spec.JobUID != "" && job.UID != spec.JobUID {
		return ManagedInspection{}, nil, fmt.Errorf("inspection Job %s/%s was replaced", spec.Namespace, spec.Name)
	}
	if err := validateManagedObject(job, spec.Identity.Instance, &spec.Identity); err != nil {
		return ManagedInspection{}, nil, fmt.Errorf("validate inspection Job %s/%s: %w", spec.Namespace, spec.Name, err)
	}
	if err := validateInspectionJobCompatibility(job, expected); err != nil {
		return ManagedInspection{}, nil, fmt.Errorf("inspection Job %s/%s has incompatible immutable configuration: %w", spec.Namespace, spec.Name, err)
	}
	pod, err := c.exactWorkerPod(ctx, job)
	if err != nil {
		return ManagedInspection{}, nil, err
	}
	if spec.PodUID != "" && pod.UID != spec.PodUID {
		return ManagedInspection{}, nil, fmt.Errorf("inspection Pod %s/%s was replaced", pod.Namespace, pod.Name)
	}
	terminal, succeeded := managedJobCompletion(job.Status)
	return ManagedInspection{Job: job.DeepCopy(), Identity: spec.Identity, Terminal: terminal, Succeeded: succeeded}, pod, nil
}

// InspectionResult reads the terminated exact-UID Pod only after validating
// the complete immutable inspection Job contract.
func (c *Client) InspectionResult(ctx context.Context, spec InspectionJobSpec) (repository.InspectionResult, error) {
	_, pod, err := c.ObserveInspectionJob(ctx, spec)
	if err != nil {
		return repository.InspectionResult{}, err
	}
	for _, status := range pod.Status.ContainerStatuses {
		if status.Name != WorkerContainerName || status.State.Terminated == nil {
			continue
		}
		result, err := repository.DecodeInspectionResult([]byte(status.State.Terminated.Message))
		if err != nil {
			return repository.InspectionResult{}, fmt.Errorf("decode inspection result for Pod %s/%s: %w", pod.Namespace, pod.Name, err)
		}
		if err := result.ValidateFor(spec.Request); err != nil {
			return repository.InspectionResult{}, fmt.Errorf("validate inspection result for Job %s/%s: %w", spec.Namespace, spec.Name, err)
		}
		return result, nil
	}
	return repository.InspectionResult{}, fmt.Errorf("inspection Pod %s/%s has no terminated %s container", pod.Namespace, pod.Name, WorkerContainerName)
}

// DeleteInspectionJob preflights the exact immutable inspection Job and its
// sole exact-UID Pod before either resource is deleted.
func (c *Client) DeleteInspectionJob(ctx context.Context, spec InspectionJobSpec) error {
	expected, err := BuildInspectionJob(spec)
	if err != nil {
		return err
	}
	jobs := c.typed.BatchV1().Jobs(spec.Namespace)
	job, err := jobs.Get(ctx, spec.Name, metav1.GetOptions{})
	if apierrors.IsNotFound(err) {
		return c.assertNoActivePodForMissingWorkerJob(ctx, spec.Namespace, spec.Name, spec.Identity)
	}
	if err != nil {
		return fmt.Errorf("get inspection Job %s/%s before deletion: %w", spec.Namespace, spec.Name, err)
	}
	if spec.JobUID != "" && job.UID != spec.JobUID {
		return fmt.Errorf("inspection Job %s/%s was replaced", spec.Namespace, spec.Name)
	}
	if err := validateManagedObject(job, spec.Identity.Instance, &spec.Identity); err != nil {
		return fmt.Errorf("refuse to delete inspection Job %s/%s: %w", spec.Namespace, spec.Name, err)
	}
	if err := validateInspectionJobCompatibility(job, expected); err != nil {
		return fmt.Errorf("refuse to delete inspection Job %s/%s with incompatible immutable configuration: %w", spec.Namespace, spec.Name, err)
	}
	pod, err := c.exactWorkerPod(ctx, job)
	if err != nil {
		return fmt.Errorf("preflight Pod for inspection Job %s/%s: %w", spec.Namespace, spec.Name, err)
	}
	if spec.PodUID != "" && pod.UID != spec.PodUID {
		return fmt.Errorf("inspection Pod %s/%s was replaced", pod.Namespace, pod.Name)
	}
	if err := validateManagedObject(pod, spec.Identity.Instance, &spec.Identity); err != nil {
		return fmt.Errorf("refuse to delete inspection Pod %s/%s: %w", spec.Namespace, pod.Name, err)
	}
	jobUID := job.UID
	foreground := metav1.DeletePropagationForeground
	if err := jobs.Delete(ctx, spec.Name, metav1.DeleteOptions{Preconditions: &metav1.Preconditions{UID: &jobUID}, PropagationPolicy: &foreground}); err != nil && !apierrors.IsNotFound(err) {
		return fmt.Errorf("delete inspection Job %s/%s: %w", spec.Namespace, spec.Name, err)
	}
	podUID := pod.UID
	if err := c.typed.CoreV1().Pods(spec.Namespace).Delete(ctx, pod.Name, metav1.DeleteOptions{Preconditions: &metav1.Preconditions{UID: &podUID}}); err != nil && !apierrors.IsNotFound(err) {
		return fmt.Errorf("delete inspection Pod %s/%s: %w", spec.Namespace, pod.Name, err)
	}
	return managedPoll(ctx, 100*time.Millisecond, func() (bool, error) {
		remaining, err := c.typed.CoreV1().Pods(spec.Namespace).Get(ctx, pod.Name, metav1.GetOptions{})
		if apierrors.IsNotFound(err) {
			return true, nil
		}
		if err != nil {
			return false, fmt.Errorf("get inspection Pod %s/%s while waiting for deletion: %w", spec.Namespace, pod.Name, err)
		}
		if remaining.UID != podUID {
			return false, fmt.Errorf("inspection Pod %s/%s was replaced while waiting for deletion", spec.Namespace, pod.Name)
		}
		return false, nil
	})
}

// validateInspectionJobCompatibility accepts only exact Kubernetes defaults
// and generated controller selector/template labels. Once those are removed
// from deep copies, every remaining Job and Pod field must be identical.
func validateInspectionJobCompatibility(actual, expected *batchv1.Job) error {
	if actual == nil || expected == nil {
		return fmt.Errorf("inspection Job is required")
	}
	actualCopy := actual.DeepCopy()
	expectedCopy := expected.DeepCopy()
	if err := normalizeGeneratedJobMetadata(actualCopy); err != nil {
		return err
	}
	normalizeInspectionJobDefaults(&actualCopy.Spec)
	normalizeInspectionJobDefaults(&expectedCopy.Spec)
	if !apiequality.Semantic.DeepEqual(actualCopy.Spec, expectedCopy.Spec) {
		return fmt.Errorf("inspection Job immutable contract differs")
	}
	return nil
}

func normalizeGeneratedJobMetadata(job *batchv1.Job) error {
	selector := job.Spec.Selector
	if selector == nil {
		return nil // Fake clients do not apply server defaults.
	}
	uid := string(job.UID)
	if uid == "" || job.Name == "" {
		return fmt.Errorf("managed Job generated metadata has no Job UID or name")
	}
	if len(selector.MatchLabels) != 1 || len(selector.MatchExpressions) != 0 || selector.MatchLabels[batchv1.ControllerUidLabel] != uid {
		return fmt.Errorf("managed Job selector differs")
	}
	labels := job.Spec.Template.Labels
	if labels["controller-uid"] != uid || labels[batchv1.ControllerUidLabel] != uid || labels["job-name"] != job.Name || labels[batchv1.JobNameLabel] != job.Name {
		return fmt.Errorf("managed Job Pod template generated labels differ")
	}
	job.Spec.Selector = nil
	delete(labels, "controller-uid")
	delete(labels, batchv1.ControllerUidLabel)
	delete(labels, "job-name")
	delete(labels, batchv1.JobNameLabel)
	return nil
}

func normalizeInspectionJobDefaults(spec *batchv1.JobSpec) {
	normalizeInt32Default(&spec.Parallelism, 1)
	normalizeInt32Default(&spec.Completions, 1)
	normalizeBoolDefault(&spec.ManualSelector, false)
	normalizeBoolDefault(&spec.Suspend, false)
	if spec.CompletionMode != nil && *spec.CompletionMode == batchv1.NonIndexedCompletion {
		spec.CompletionMode = nil
	}
	if spec.PodReplacementPolicy != nil && *spec.PodReplacementPolicy == batchv1.TerminatingOrFailed {
		spec.PodReplacementPolicy = nil
	}
	normalizeInspectionPodDefaults(&spec.Template.Spec)
}

func normalizeInspectionPodDefaults(pod *corev1.PodSpec) {
	if pod.ServiceAccountName == "default" {
		pod.ServiceAccountName = ""
	}
	if pod.DeprecatedServiceAccount == "default" {
		pod.DeprecatedServiceAccount = ""
	}
	if pod.DNSPolicy == corev1.DNSClusterFirst {
		pod.DNSPolicy = ""
	}
	if pod.SchedulerName == corev1.DefaultSchedulerName {
		pod.SchedulerName = ""
	}
	normalizeInt64Default(&pod.TerminationGracePeriodSeconds, 30)
	if pod.SecurityContext != nil && apiequality.Semantic.DeepEqual(*pod.SecurityContext, corev1.PodSecurityContext{}) {
		pod.SecurityContext = nil
	}
	normalizeBoolDefault(&pod.EnableServiceLinks, true)
	if pod.PreemptionPolicy != nil && *pod.PreemptionPolicy == corev1.PreemptLowerPriority {
		pod.PreemptionPolicy = nil
	}
}

func normalizeInt32Default(value **int32, defaultValue int32) {
	if *value != nil && **value == defaultValue {
		*value = nil
	}
}

func normalizeInt64Default(value **int64, defaultValue int64) {
	if *value != nil && **value == defaultValue {
		*value = nil
	}
}

func normalizeBoolDefault(value **bool, defaultValue bool) {
	if *value != nil && **value == defaultValue {
		*value = nil
	}
}
