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
	return inspections, nil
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
	if !apiequality.Semantic.DeepEqual(existing.Spec, expected.Spec) {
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
	if !apiequality.Semantic.DeepEqual(job.Spec, expected.Spec) {
		return ManagedInspection{}, nil, fmt.Errorf("inspection Job %s/%s has incompatible immutable configuration", spec.Namespace, spec.Name)
	}
	pod, err := c.exactWorkerPod(ctx, job)
	if err != nil {
		return ManagedInspection{}, nil, err
	}
	terminal, succeeded := managedJobCompletion(job.Status)
	return ManagedInspection{Job: job.DeepCopy(), Identity: spec.Identity, Terminal: terminal, Succeeded: succeeded}, pod, nil
}

// InspectionResult reads the terminated exact-UID Pod and rejects a result
// whose request identity or requested facts differ from this Job's request.
func (c *Client) InspectionResult(ctx context.Context, namespace, name string, identity ManagedIdentity, request repository.InspectionRequest) (repository.InspectionResult, error) {
	if err := request.Validate(); err != nil {
		return repository.InspectionResult{}, err
	}
	if request.RunID != identity.RunID || request.Operation != identity.Operation || request.Repository.PVC != identity.SourcePVC {
		return repository.InspectionResult{}, fmt.Errorf("inspection request does not match Job identity")
	}
	_, pod, err := c.ObserveManagedWorker(ctx, namespace, name, identity)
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
		if err := result.ValidateFor(request); err != nil {
			return repository.InspectionResult{}, fmt.Errorf("validate inspection result for Job %s/%s: %w", namespace, name, err)
		}
		return result, nil
	}
	return repository.InspectionResult{}, fmt.Errorf("inspection Pod %s/%s has no terminated %s container", pod.Namespace, pod.Name, WorkerContainerName)
}

// DeleteInspectionJob uses the exact same ownership and exact-UID-Pod
// preflight as other ephemeral Jobs. S5 calls it immediately after consuming a
// terminal inspection result; inspection Jobs are never retained history.
func (c *Client) DeleteInspectionJob(ctx context.Context, namespace, name string, identity ManagedIdentity) error {
	return c.DeleteManagedWorker(ctx, namespace, name, identity)
}
