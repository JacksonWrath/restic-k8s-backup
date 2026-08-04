package kube

import (
	"context"
	"encoding/json"
	"fmt"
	"slices"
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

// ListManagedInspections inventories only Jobs with the exact NFS-only
// inspection shape. S5 counts active entries from this list alongside active
// backup and restore workers; it must not infer inspection state from names.
func (c *Client) ListManagedInspections(ctx context.Context, namespace string, selector WorkerSelector) ([]ManagedInspection, error) {
	if _, err := StableMetadata(selector.Instance); err != nil {
		return nil, err
	}
	if selector.SourcePVC != "" {
		if err := validateFinalLabelValue("source PVC", selector.SourcePVC); err != nil {
			return nil, err
		}
	}
	if selector.Operation != "" {
		if err := selector.Operation.Validate(); err != nil {
			return nil, err
		}
	}
	jobs, err := c.typed.BatchV1().Jobs(namespace).List(ctx, metav1.ListOptions{LabelSelector: stableSelector(selector.Instance)})
	if err != nil {
		return nil, fmt.Errorf("list managed inspection Jobs: %w", err)
	}
	inspections := make([]ManagedInspection, 0)
	for index := range jobs.Items {
		job := &jobs.Items[index]
		if !hasEphemeralRunID(job.Labels) {
			continue
		}
		identity, err := identityFromJob(job, selector.Instance)
		if err != nil {
			return nil, fmt.Errorf("managed inspection Job %s/%s: %w", job.Namespace, job.Name, err)
		}
		matches, err := hasInspectionShape(job)
		if err != nil {
			return nil, fmt.Errorf("managed inspection Job %s/%s: %w", job.Namespace, job.Name, err)
		}
		if !matches {
			continue
		}
		if selector.SourcePVC != "" && selector.SourcePVC != identity.SourcePVC {
			continue
		}
		if selector.Operation != "" && selector.Operation != identity.Operation {
			continue
		}
		terminal, succeeded := managedJobCompletion(job.Status)
		inspections = append(inspections, ManagedInspection{Job: job.DeepCopy(), Identity: identity, Terminal: terminal, Succeeded: succeeded})
	}
	if err := c.validateActiveInspectionPods(ctx, namespace, selector, inspections); err != nil {
		return nil, err
	}
	return inspections, nil
}

// validateActiveInspectionPods gives inspection Pods the same fail-closed
// capacity accounting as workers. A shaped active Pod without one exact
// inventoried Job is uncertainty, not evidence that capacity is free.
func (c *Client) validateActiveInspectionPods(ctx context.Context, namespace string, selector WorkerSelector, inspections []ManagedInspection) error {
	byUID := make(map[types.UID]int, len(inspections))
	for index := range inspections {
		if uid := inspections[index].Job.UID; uid != "" {
			byUID[uid] = index
		}
	}
	pods, err := c.typed.CoreV1().Pods(namespace).List(ctx, metav1.ListOptions{LabelSelector: stableSelector(selector.Instance)})
	if err != nil {
		return fmt.Errorf("list managed inspection Pods: %w", err)
	}
	seen := make(map[types.UID]string)
	for index := range pods.Items {
		pod := &pods.Items[index]
		if !hasEphemeralRunID(pod.Labels) || isTerminalPod(pod) || !looksLikeInspectionPod(pod) {
			continue
		}
		identity, err := identityFromObject(pod, selector.Instance)
		if err != nil {
			return fmt.Errorf("active managed inspection Pod %s/%s: %w", pod.Namespace, pod.Name, err)
		}
		if selector.SourcePVC != "" && selector.SourcePVC != identity.SourcePVC {
			continue
		}
		if selector.Operation != "" && selector.Operation != identity.Operation {
			continue
		}
		owner := metav1.GetControllerOf(pod)
		if owner == nil || owner.Kind != "Job" || owner.Name == "" {
			return fmt.Errorf("active managed inspection Pod %s/%s has no exact controlling Job", pod.Namespace, pod.Name)
		}
		inspectionIndex, found := byUID[owner.UID]
		if !found || inspections[inspectionIndex].Job.Name != owner.Name {
			return fmt.Errorf("active managed inspection Pod %s/%s is not controlled by an inventoried exact Job UID", pod.Namespace, pod.Name)
		}
		if inspections[inspectionIndex].Identity != identity {
			return fmt.Errorf("active managed inspection Pod %s/%s identity does not match its controlling Job", pod.Namespace, pod.Name)
		}
		if inspections[inspectionIndex].Terminal {
			return fmt.Errorf("active managed inspection Pod %s/%s is controlled by a terminal Job", pod.Namespace, pod.Name)
		}
		if prior, duplicate := seen[owner.UID]; duplicate {
			return fmt.Errorf("active managed inspection Job %s/%s UID %q has multiple Pods %q and %q", namespace, owner.Name, owner.UID, prior, pod.Name)
		}
		seen[owner.UID] = pod.Name
	}
	return nil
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
			Containers: []corev1.Container{{Name: WorkerContainerName, Image: spec.Image, Args: append([]string(nil), spec.Args...), Env: env, VolumeMounts: mounts, TerminationMessagePath: run.TerminationLogPath, TerminationMessagePolicy: corev1.TerminationMessageFallbackToLogsOnError}},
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
		return nil, fmt.Errorf("create inspection Job %s/%s: %w", spec.Namespace, spec.Name, err)
	}
	existing, err := jobs.Get(ctx, spec.Name, metav1.GetOptions{})
	if err != nil {
		return nil, fmt.Errorf("get existing inspection Job %s/%s: %w", spec.Namespace, spec.Name, err)
	}
	if err := validateManagedObject(existing, spec.Identity.Instance, &spec.Identity); err != nil {
		return nil, fmt.Errorf("inspection Job collision %s/%s was left untouched: %w", spec.Namespace, spec.Name, err)
	}
	if err := validateInspectionJobCompatibility(existing, expected); err != nil {
		return nil, fmt.Errorf("managed inspection Job %s/%s has incompatible immutable configuration and was left untouched", spec.Namespace, spec.Name)
	}
	return existing, nil
}

// ObserveInspectionJob reattaches only to an exact immutable inspection Job
// specification and its sole exact-UID Pod. A matching label set alone never
// authorizes S5 to consume a result from a same-named collision.
func (c *Client) ObserveInspectionJob(ctx context.Context, spec InspectionJobSpec) (ManagedInspection, *corev1.Pod, error) {
	expected, err := BuildInspectionJob(spec)
	if err != nil {
		return ManagedInspection{}, nil, err
	}
	job, err := c.typed.BatchV1().Jobs(spec.Namespace).Get(ctx, spec.Name, metav1.GetOptions{})
	if err != nil {
		return ManagedInspection{}, nil, fmt.Errorf("get inspection Job %s/%s: %w", spec.Namespace, spec.Name, err)
	}
	if err := validateManagedObject(job, spec.Identity.Instance, &spec.Identity); err != nil {
		return ManagedInspection{}, nil, fmt.Errorf("validate inspection Job %s/%s: %w", spec.Namespace, spec.Name, err)
	}
	if err := validateInspectionJobCompatibility(job, expected); err != nil {
		return ManagedInspection{}, nil, fmt.Errorf("inspection Job %s/%s has incompatible immutable configuration", spec.Namespace, spec.Name)
	}
	pod, err := c.exactWorkerPod(ctx, job)
	if err != nil {
		return ManagedInspection{}, nil, err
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
	if err := validateManagedObject(job, spec.Identity.Instance, &spec.Identity); err != nil {
		return fmt.Errorf("refuse to delete inspection Job %s/%s: %w", spec.Namespace, spec.Name, err)
	}
	if err := validateInspectionJobCompatibility(job, expected); err != nil {
		return fmt.Errorf("refuse to delete inspection Job %s/%s with incompatible immutable configuration", spec.Namespace, spec.Name)
	}
	pod, err := c.exactWorkerPod(ctx, job)
	if err != nil {
		return fmt.Errorf("preflight Pod for inspection Job %s/%s: %w", spec.Namespace, spec.Name, err)
	}
	if err := validateManagedObject(pod, spec.Identity.Instance, &spec.Identity); err != nil {
		return fmt.Errorf("refuse to delete inspection Pod %s/%s: %w", spec.Namespace, pod.Name, err)
	}
	jobUID := job.UID
	if err := jobs.Delete(ctx, spec.Name, metav1.DeleteOptions{Preconditions: &metav1.Preconditions{UID: &jobUID}}); err != nil && !apierrors.IsNotFound(err) {
		return fmt.Errorf("delete inspection Job %s/%s: %w", spec.Namespace, spec.Name, err)
	}
	podUID := pod.UID
	if err := c.typed.CoreV1().Pods(spec.Namespace).Delete(ctx, pod.Name, metav1.DeleteOptions{Preconditions: &metav1.Preconditions{UID: &podUID}}); err != nil && !apierrors.IsNotFound(err) {
		return fmt.Errorf("delete inspection Pod %s/%s: %w", spec.Namespace, pod.Name, err)
	}
	return nil
}

// validateInspectionJobCompatibility accepts only Kubernetes' known defaults
// and generated controller selector/template labels. Every inspection-relevant
// field remains exact so a same-label Job cannot be adopted after mutation.
func validateInspectionJobCompatibility(actual, expected *batchv1.Job) error {
	if actual == nil || expected == nil {
		return fmt.Errorf("inspection Job is required")
	}
	if actual.Spec.BackoffLimit == nil || *actual.Spec.BackoffLimit != 0 || actual.Spec.ActiveDeadlineSeconds == nil || expected.Spec.ActiveDeadlineSeconds == nil || *actual.Spec.ActiveDeadlineSeconds != *expected.Spec.ActiveDeadlineSeconds {
		return fmt.Errorf("inspection Job lifecycle differs")
	}
	if effectiveJobInt(actual.Spec.Parallelism, 1) != 1 || effectiveJobInt(actual.Spec.Completions, 1) != 1 || actual.Spec.ManualSelector != nil && *actual.Spec.ManualSelector || actual.Spec.Suspend != nil && *actual.Spec.Suspend {
		return fmt.Errorf("inspection Job must remain serial and unsuspended")
	}
	if actual.Spec.CompletionMode != nil && *actual.Spec.CompletionMode != batchv1.NonIndexedCompletion {
		return fmt.Errorf("inspection Job completion mode differs")
	}
	if actual.Spec.TTLSecondsAfterFinished != nil || actual.Spec.PodFailurePolicy != nil || actual.Spec.SuccessPolicy != nil || actual.Spec.ManagedBy != nil {
		return fmt.Errorf("inspection Job has unsupported lifecycle configuration")
	}
	if err := validateGeneratedInspectionSelector(actual); err != nil {
		return err
	}
	if err := validateInspectionTemplateLabels(actual, expected); err != nil {
		return err
	}
	if len(actual.Spec.Template.Annotations) != 0 || !slices.Equal(actual.Spec.Template.Finalizers, expected.Spec.Template.Finalizers) {
		return fmt.Errorf("inspection Pod template metadata differs")
	}
	pod := actual.Spec.Template.Spec
	if pod.RestartPolicy != corev1.RestartPolicyNever || len(pod.InitContainers) != 0 || len(pod.EphemeralContainers) != 0 || len(pod.Containers) != 1 || len(pod.Volumes) != 1 {
		return fmt.Errorf("inspection Pod shape differs")
	}
	if pod.ServiceAccountName != "" && pod.ServiceAccountName != "default" || pod.DNSPolicy != "" && pod.DNSPolicy != corev1.DNSClusterFirst || pod.SchedulerName != "" && pod.SchedulerName != corev1.DefaultSchedulerName || pod.TerminationGracePeriodSeconds != nil && *pod.TerminationGracePeriodSeconds != 30 {
		return fmt.Errorf("inspection Pod defaults differ")
	}
	if pod.HostNetwork || pod.HostPID || pod.HostIPC || pod.ShareProcessNamespace != nil || pod.SecurityContext != nil || pod.Affinity != nil || pod.NodeSelector != nil || len(pod.Tolerations) != 0 || len(pod.ImagePullSecrets) != 0 || pod.PriorityClassName != "" || pod.RuntimeClassName != nil || pod.Hostname != "" || pod.Subdomain != "" || pod.NodeName != "" || len(pod.HostAliases) != 0 || pod.DNSConfig != nil || pod.AutomountServiceAccountToken != nil {
		return fmt.Errorf("inspection Pod has unsupported scheduling or security configuration")
	}
	if pod.EnableServiceLinks != nil && !*pod.EnableServiceLinks || pod.PreemptionPolicy != nil && *pod.PreemptionPolicy != corev1.PreemptLowerPriority {
		return fmt.Errorf("inspection Pod default policy differs")
	}
	if !apiequality.Semantic.DeepEqual(pod.Volumes, expected.Spec.Template.Spec.Volumes) {
		return fmt.Errorf("inspection repository volume differs")
	}
	if err := validateInspectionContainer(pod.Containers[0], expected.Spec.Template.Spec.Containers[0]); err != nil {
		return err
	}
	return nil
}

func effectiveJobInt(value *int32, defaultValue int32) int32 {
	if value == nil {
		return defaultValue
	}
	return *value
}

func validateGeneratedInspectionSelector(job *batchv1.Job) error {
	if job.Spec.Selector == nil {
		return nil // fake clients do not apply server defaults.
	}
	labels := job.Spec.Selector.MatchLabels
	if len(labels) != 1 || labels["batch.kubernetes.io/controller-uid"] == "" || len(job.Spec.Selector.MatchExpressions) != 0 {
		return fmt.Errorf("inspection Job selector differs")
	}
	return nil
}

func validateInspectionTemplateLabels(actual, expected *batchv1.Job) error {
	labels := actual.Spec.Template.Labels
	for key, value := range expected.Spec.Template.Labels {
		if labels[key] != value {
			return fmt.Errorf("inspection Pod template managed label %s differs", key)
		}
	}
	for key, value := range labels {
		if _, managed := expected.Spec.Template.Labels[key]; managed {
			continue
		}
		if key != "batch.kubernetes.io/controller-uid" && key != "batch.kubernetes.io/job-name" || value == "" {
			return fmt.Errorf("inspection Pod template has unexpected label %s", key)
		}
	}
	if actual.Spec.Selector != nil && labels["batch.kubernetes.io/controller-uid"] != actual.Spec.Selector.MatchLabels["batch.kubernetes.io/controller-uid"] {
		return fmt.Errorf("inspection Pod template controller UID differs from selector")
	}
	return nil
}

func validateInspectionContainer(actual, expected corev1.Container) error {
	if actual.Name != expected.Name || actual.Image != expected.Image || !slices.Equal(actual.Command, expected.Command) || !slices.Equal(actual.Args, expected.Args) || !apiequality.Semantic.DeepEqual(actual.Env, expected.Env) || !apiequality.Semantic.DeepEqual(actual.VolumeMounts, expected.VolumeMounts) {
		return fmt.Errorf("inspection worker image, arguments, environment, or mounts differ")
	}
	if actual.TerminationMessagePath != expected.TerminationMessagePath || actual.TerminationMessagePolicy != expected.TerminationMessagePolicy || actual.WorkingDir != "" || len(actual.EnvFrom) != 0 || len(actual.Ports) != 0 || len(actual.VolumeDevices) != 0 || actual.Lifecycle != nil || actual.LivenessProbe != nil || actual.ReadinessProbe != nil || actual.StartupProbe != nil || actual.SecurityContext != nil || actual.Stdin || actual.StdinOnce || actual.TTY || len(actual.ResizePolicy) != 0 || !apiequality.Semantic.DeepEqual(actual.Resources, corev1.ResourceRequirements{}) {
		return fmt.Errorf("inspection worker has unsupported container configuration")
	}
	if actual.ImagePullPolicy != "" && actual.ImagePullPolicy != corev1.PullIfNotPresent {
		return fmt.Errorf("inspection worker image pull policy differs")
	}
	return nil
}
