package kube

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"sort"
	"time"

	"github.com/daleajackson/restic-k8s-backup/internal/run"
	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	apiequality "k8s.io/apimachinery/pkg/api/equality"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	apiresource "k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/validation"
)

const (
	ManagedCredentialSecretName = "backup-restic-credentials"
	ManagedCredentialSecretKey  = "password"
	ManagedNFSClaimName         = "backup-nfs-pvc"
	managedNFSPVNamePrefix      = "backup-nfs-pv-"
	managedNFSCapacity          = "100Ti"

	WorkerContainerName    = "restic-worker"
	NFSVolumeName          = "restic-repository"
	CloneVolumeName        = "source-clone"
	VerificationVolumeName = "verification-target"
	RestoreVolumeName      = "restore-target"
	NFSMountPath           = "/repository"
	CloneMountPath         = "/source"
	VerificationMountPath  = "/verify"
	RestoreMountPath       = "/target"

	VerificationContextAnnotation = "backup.restic.io/verification-context"
	RestoreTargetUIDAnnotation    = "backup.restic.io/restore-target-uid"
)

// ManagedMetadata identifies the installation that owns a resource.
// Ephemeral resources also identify the run, source PVC and operation.
type ManagedMetadata struct {
	Labels map[string]string
}

func StableMetadata(instance string) (ManagedMetadata, error) {
	if err := validateFinalLabelValue("instance", instance); err != nil {
		return ManagedMetadata{}, err
	}
	return ManagedMetadata{Labels: map[string]string{
		run.LabelManagedBy: run.ManagedByValue,
		run.LabelInstance:  instance,
	}}, nil
}

func EphemeralMetadata(instance string, id run.ID, sourcePVC string, operation run.Operation) (ManagedMetadata, error) {
	stable, err := StableMetadata(instance)
	if err != nil {
		return ManagedMetadata{}, err
	}
	if err := id.Validate(); err != nil {
		return ManagedMetadata{}, fmt.Errorf("run ID: %w", err)
	}
	if err := validateFinalLabelValue("source PVC", sourcePVC); err != nil {
		return ManagedMetadata{}, err
	}
	if err := operation.Validate(); err != nil {
		return ManagedMetadata{}, err
	}
	stable.Labels[run.LabelRunID] = string(id)
	stable.Labels[run.LabelSourcePVC] = sourcePVC
	stable.Labels[run.LabelOperation] = string(operation)
	return stable, nil
}

func validateFinalLabelValue(field, value string) error {
	if value == "" || len(validation.IsValidLabelValue(value)) != 0 {
		return fmt.Errorf("%s must be a non-empty Kubernetes label value", field)
	}
	return nil
}

func (metadata ManagedMetadata) objectMeta(name, namespace string) metav1.ObjectMeta {
	return metav1.ObjectMeta{Name: name, Namespace: namespace, Labels: copyManagedLabels(metadata.Labels)}
}

func copyManagedLabels(source map[string]string) map[string]string {
	if source == nil {
		return nil
	}
	copy := make(map[string]string, len(source))
	for key, value := range source {
		copy[key] = value
	}
	return copy
}

func managedStringPointer(value string) *string { return &value }

func managedJobCompletion(status batchv1.JobStatus) (bool, bool) {
	for _, condition := range status.Conditions {
		switch {
		case condition.Type == batchv1.JobComplete && condition.Status == corev1.ConditionTrue:
			return true, true
		case condition.Type == batchv1.JobFailed && condition.Status == corev1.ConditionTrue:
			return true, false
		}
	}
	if status.Succeeded > 0 {
		return true, true
	}
	if status.Failed > 0 {
		return true, false
	}
	return false, false
}

func managedPoll(ctx context.Context, interval time.Duration, check func() (bool, error)) error {
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		done, err := check()
		if err != nil {
			return err
		}
		if done {
			return nil
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-ticker.C:
		}
	}
}

// ManagedIdentity is required for all normal lifecycle mutation. It makes a
// same-named object unusable unless it proves its installation and ephemeral
// identity first.
type ManagedIdentity struct {
	Instance  string
	RunID     run.ID
	SourcePVC string
	Operation run.Operation
}

func (identity ManagedIdentity) metadata() (ManagedMetadata, error) {
	return EphemeralMetadata(identity.Instance, identity.RunID, identity.SourcePVC, identity.Operation)
}

func validateManagedObject(object metav1.Object, instance string, identity *ManagedIdentity) error {
	labels := object.GetLabels()
	if labels[run.LabelManagedBy] != run.ManagedByValue || labels[run.LabelInstance] != instance {
		return fmt.Errorf("resource %s does not have this installation's stable labels", object.GetName())
	}
	if identity == nil {
		return nil
	}
	if err := identity.RunID.Validate(); err != nil {
		return fmt.Errorf("expected run ID: %w", err)
	}
	if labels[run.LabelRunID] != string(identity.RunID) || labels[run.LabelSourcePVC] != identity.SourcePVC || labels[run.LabelOperation] != string(identity.Operation) {
		return fmt.Errorf("resource %s does not match its expected run identity", object.GetName())
	}
	return nil
}

// ListEnabledPVCs discovers only PVCs that explicitly opt into backups.
func (c *Client) ListEnabledPVCs(ctx context.Context, namespace string) ([]corev1.PersistentVolumeClaim, error) {
	list, err := c.typed.CoreV1().PersistentVolumeClaims(namespace).List(ctx, metav1.ListOptions{LabelSelector: run.LabelEnabled + "=true"})
	if err != nil {
		return nil, fmt.Errorf("list enabled PVCs: %w", err)
	}
	items := append([]corev1.PersistentVolumeClaim(nil), list.Items...)
	sort.Slice(items, func(i, j int) bool { return items[i].Name < items[j].Name })
	return items, nil
}

type WorkerSelector struct {
	Instance  string
	SourcePVC string
	Operation run.Operation
}

// ManagedWorker is a Job whose labels prove it belongs to this installation.
// PodUID is populated only by exact observation, never by discovery.
type ManagedWorker struct {
	Job       *batchv1.Job
	PodUID    types.UID
	Identity  ManagedIdentity
	Terminal  bool
	Succeeded bool
}

// ManagedWorkInventory classifies every ephemeral Job once, then validates
// active Pods through their exact controlling Job UID. Pod admission may add
// volumes, mounts, or containers, so a Pod's shape is not a durable work-kind
// identity.
type ManagedWorkInventory struct {
	Workers     []ManagedWorker
	Inspections []ManagedInspection
}

type inventoriedManagedJob struct {
	name     string
	kind     string
	identity ManagedIdentity
	terminal bool
}

func (c *Client) ListManagedWork(ctx context.Context, namespace string, selector WorkerSelector) (ManagedWorkInventory, error) {
	result, err := c.listManagedWorkOnce(ctx, namespace, selector)
	if _, refresh := err.(*managedInventoryRefreshError); !refresh {
		return result, err
	}
	result, err = c.listManagedWorkOnce(ctx, namespace, selector)
	if refresh, ok := err.(*managedInventoryRefreshError); ok {
		return ManagedWorkInventory{}, refresh.err
	}
	return result, err
}

// managedInventoryRefreshError identifies the one cross-resource observation
// window that can be resolved by immediately repeating the exact inventory:
// a managed Pod can appear after the Job list but before the Pod list. A
// second mismatch is durable uncertainty and is returned to the caller.
type managedInventoryRefreshError struct{ err error }

func (e *managedInventoryRefreshError) Error() string { return e.err.Error() }
func (e *managedInventoryRefreshError) Unwrap() error { return e.err }

func (c *Client) listManagedWorkOnce(ctx context.Context, namespace string, selector WorkerSelector) (ManagedWorkInventory, error) {
	if _, err := StableMetadata(selector.Instance); err != nil {
		return ManagedWorkInventory{}, err
	}
	if selector.SourcePVC != "" {
		if err := validateFinalLabelValue("source PVC", selector.SourcePVC); err != nil {
			return ManagedWorkInventory{}, err
		}
	}
	if selector.Operation != "" {
		if err := selector.Operation.Validate(); err != nil {
			return ManagedWorkInventory{}, err
		}
	}
	list, err := c.typed.BatchV1().Jobs(namespace).List(ctx, metav1.ListOptions{LabelSelector: stableSelector(selector.Instance)})
	if err != nil {
		return ManagedWorkInventory{}, fmt.Errorf("list managed Jobs: %w", err)
	}
	result := ManagedWorkInventory{Workers: make([]ManagedWorker, 0, len(list.Items))}
	byUID := make(map[types.UID]inventoriedManagedJob, len(list.Items))
	for index := range list.Items {
		job := &list.Items[index]
		if !hasEphemeralRunID(job.GetLabels()) {
			// CronJob-derived orchestrator Jobs carry only the stable labels.
			// Their absence of run-id proves that they are not ephemeral PVC work.
			continue
		}
		identity, err := identityFromJob(job, selector.Instance)
		if err != nil {
			return ManagedWorkInventory{}, fmt.Errorf("managed Job %s/%s: %w", job.Namespace, job.Name, err)
		}
		inspection, err := hasInspectionShape(job)
		if err != nil {
			return ManagedWorkInventory{}, fmt.Errorf("managed Job %s/%s has ambiguous inspection shape: %w", job.Namespace, job.Name, err)
		}
		if selector.SourcePVC != "" && identity.SourcePVC != selector.SourcePVC {
			continue
		}
		if selector.Operation != "" && identity.Operation != selector.Operation {
			continue
		}
		terminal, succeeded := managedJobCompletion(job.Status)
		kind := "worker"
		if inspection {
			kind = "inspection"
			result.Inspections = append(result.Inspections, ManagedInspection{Job: job.DeepCopy(), Identity: identity, Terminal: terminal, Succeeded: succeeded})
		} else {
			result.Workers = append(result.Workers, ManagedWorker{Job: job.DeepCopy(), Identity: identity, Terminal: terminal, Succeeded: succeeded})
		}
		if job.UID == "" {
			continue
		}
		if prior, duplicate := byUID[job.UID]; duplicate {
			return ManagedWorkInventory{}, fmt.Errorf("managed Jobs %s/%s and %s/%s share UID %q", namespace, prior.name, namespace, job.Name, job.UID)
		}
		byUID[job.UID] = inventoriedManagedJob{name: job.Name, kind: kind, identity: identity, terminal: terminal}
	}
	if err := c.validateActiveManagedWorkPods(ctx, namespace, selector, byUID); err != nil {
		return ManagedWorkInventory{}, err
	}
	sort.Slice(result.Workers, func(i, j int) bool { return result.Workers[i].Job.Name < result.Workers[j].Job.Name })
	sort.Slice(result.Inspections, func(i, j int) bool { return result.Inspections[i].Job.Name < result.Inspections[j].Job.Name })
	return result, nil
}

func hasEphemeralRunID(labels map[string]string) bool {
	_, found := labels[run.LabelRunID]
	return found
}

// validateActiveManagedWorkPods ensures that every active ephemeral Pod is
// tied to one exact classified Job UID. An orphan or inconsistent active Pod
// reserves capacity by failing discovery rather than disappearing from
// dispatch accounting. Terminal orphan Pods do not consume capacity.
func (c *Client) validateActiveManagedWorkPods(ctx context.Context, namespace string, selector WorkerSelector, byUID map[types.UID]inventoriedManagedJob) error {
	pods, err := c.typed.CoreV1().Pods(namespace).List(ctx, metav1.ListOptions{LabelSelector: stableSelector(selector.Instance)})
	if err != nil {
		return fmt.Errorf("list managed Pods: %w", err)
	}
	seen := make(map[types.UID]string)
	for index := range pods.Items {
		pod := &pods.Items[index]
		if !hasEphemeralRunID(pod.GetLabels()) || isTerminalPod(pod) {
			continue
		}
		identity, err := identityFromObject(pod, selector.Instance)
		if err != nil {
			return fmt.Errorf("active managed Pod %s/%s: %w", pod.Namespace, pod.Name, err)
		}
		if selector.SourcePVC != "" && identity.SourcePVC != selector.SourcePVC {
			continue
		}
		if selector.Operation != "" && identity.Operation != selector.Operation {
			continue
		}
		owner := metav1.GetControllerOf(pod)
		if owner == nil || owner.Kind != "Job" || owner.Name == "" {
			return fmt.Errorf("active managed Pod %s/%s has no exact controlling Job", pod.Namespace, pod.Name)
		}
		job, found := byUID[owner.UID]
		if !found || job.name != owner.Name {
			return &managedInventoryRefreshError{err: fmt.Errorf("active managed Pod %s/%s is not controlled by an inventoried exact Job UID", pod.Namespace, pod.Name)}
		}
		if job.identity != identity {
			return fmt.Errorf("active managed %s Pod %s/%s identity does not match its controlling Job", job.kind, pod.Namespace, pod.Name)
		}
		if job.terminal {
			return fmt.Errorf("active managed %s Pod %s/%s is controlled by a terminal Job", job.kind, pod.Namespace, pod.Name)
		}
		if prior, duplicate := seen[owner.UID]; duplicate {
			return fmt.Errorf("active managed %s Job %s/%s UID %q has multiple Pods %q and %q", job.kind, namespace, owner.Name, owner.UID, prior, pod.Name)
		}
		seen[owner.UID] = pod.Name
	}
	return nil
}

func isTerminalPod(pod *corev1.Pod) bool {
	return pod.Status.Phase == corev1.PodSucceeded || pod.Status.Phase == corev1.PodFailed
}

func stableSelector(instance string) string {
	return run.LabelManagedBy + "=" + run.ManagedByValue + "," + run.LabelInstance + "=" + instance
}

func identityFromJob(job *batchv1.Job, instance string) (ManagedIdentity, error) {
	return identityFromObject(job, instance)
}

func identityFromObject(object metav1.Object, instance string) (ManagedIdentity, error) {
	if err := validateManagedObject(object, instance, nil); err != nil {
		return ManagedIdentity{}, err
	}
	labels := object.GetLabels()
	id, err := run.ParseID(labels[run.LabelRunID])
	if err != nil {
		return ManagedIdentity{}, err
	}
	operation, err := run.ParseOperation(labels[run.LabelOperation])
	if err != nil {
		return ManagedIdentity{}, err
	}
	identity := ManagedIdentity{Instance: instance, RunID: id, SourcePVC: labels[run.LabelSourcePVC], Operation: operation}
	if _, err := identity.metadata(); err != nil {
		return ManagedIdentity{}, err
	}
	if err := validateManagedObject(object, instance, &identity); err != nil {
		return ManagedIdentity{}, err
	}
	return identity, nil
}

// ObserveManagedWorker reads the current Job and its sole exact-UID Pod. A
// missing, ambiguous, or unrelated Pod is an observation failure, never a
// reason to create, delete, or otherwise mutate a replacement resource.
func (c *Client) ObserveManagedWorker(ctx context.Context, namespace, name string, identity ManagedIdentity) (ManagedWorker, *corev1.Pod, error) {
	job, err := c.typed.BatchV1().Jobs(namespace).Get(ctx, name, metav1.GetOptions{})
	if err != nil {
		return ManagedWorker{}, nil, fmt.Errorf("get managed worker Job %s/%s: %w", namespace, name, err)
	}
	if err := validateManagedObject(job, identity.Instance, &identity); err != nil {
		return ManagedWorker{}, nil, fmt.Errorf("validate managed worker Job %s/%s: %w", namespace, name, err)
	}
	pod, err := c.exactWorkerPod(ctx, job)
	if err != nil {
		return ManagedWorker{}, nil, err
	}
	terminal, succeeded := managedJobCompletion(job.Status)
	return ManagedWorker{Job: job, PodUID: pod.UID, Identity: identity, Terminal: terminal, Succeeded: succeeded}, pod, nil
}

func (c *Client) exactWorkerPod(ctx context.Context, job *batchv1.Job) (*corev1.Pod, error) {
	pod, err := c.exactWorkerPodOrNone(ctx, job)
	if err != nil {
		return nil, err
	}
	if pod == nil {
		return nil, fmt.Errorf("worker Job %s/%s UID %q has 0 controlled Pods; exactly one is required for observation", job.Namespace, job.Name, job.UID)
	}
	return pod, nil
}

// ErrUnreadableWorkerResult distinguishes missing or malformed termination
// messages on an observed worker from failures to establish its identity.
var ErrUnreadableWorkerResult = errors.New("unreadable worker result")

// TerminalResult keeps proven milestones even if the Job claims success
// despite a failed Pod or container.
type TerminalResult struct {
	run.Result
	ContradictoryStatus bool
}

// WorkerResult decodes the bounded structured termination message emitted by
// the sole worker container and verifies it belongs to the expected run.
func (c *Client) WorkerResult(ctx context.Context, worker ManagedWorker) (TerminalResult, error) {
	namespace, name, identity := worker.Job.Namespace, worker.Job.Name, worker.Identity
	exact, pod, err := c.ObserveManagedWorker(ctx, namespace, name, identity)
	if err != nil {
		return TerminalResult{}, err
	}
	if exact.Job.UID != worker.Job.UID || (worker.PodUID != "" && worker.PodUID != pod.UID) || !exact.Terminal || exact.Succeeded != worker.Succeeded {
		return TerminalResult{}, fmt.Errorf("terminal worker Job %s/%s changed before result collection", namespace, name)
	}
	if err := validateManagedObject(pod, identity.Instance, &identity); err != nil {
		return TerminalResult{}, err
	}
	status, err := terminatedWorkerStatus(pod)
	if err != nil {
		return TerminalResult{}, err
	}
	result, err := run.Decode([]byte(status.State.Terminated.Message))
	if err != nil {
		return TerminalResult{}, fmt.Errorf("%w for Pod %s/%s: %w", ErrUnreadableWorkerResult, pod.Namespace, pod.Name, err)
	}
	if result.RunID != identity.RunID || result.Operation != identity.Operation {
		return TerminalResult{}, fmt.Errorf("worker result identity does not match Job %s/%s", namespace, name)
	}
	contradiction := exact.Succeeded && (pod.Status.Phase != corev1.PodSucceeded || status.State.Terminated.ExitCode != 0 || exact.Job.Status.Failed != 0)
	if result.ErrorCode == run.RestoreTargetENOSPC {
		contradiction = !confirmedWorkerFailure(exact.Job, pod, status)
	}
	return TerminalResult{Result: result, ContradictoryStatus: contradiction}, nil
}

func terminatedWorkerStatus(pod *corev1.Pod) (*corev1.ContainerStatus, error) {
	var found *corev1.ContainerStatus
	for i := range pod.Status.ContainerStatuses {
		status := &pod.Status.ContainerStatuses[i]
		if status.Name != WorkerContainerName {
			continue
		}
		if found != nil {
			return nil, fmt.Errorf("worker Pod %s/%s has ambiguous container status", pod.Namespace, pod.Name)
		}
		found = status
	}
	if found == nil || found.State.Terminated == nil {
		return nil, fmt.Errorf("%w: worker Pod %s/%s has no terminated %s container", ErrUnreadableWorkerResult, pod.Namespace, pod.Name, WorkerContainerName)
	}
	return found, nil
}

// Capacity evidence can authorize another writer. The worker CLI exits 1
// when it reports an error. A failed Pod count alone cannot rule out a deadline.
func confirmedWorkerFailure(job *batchv1.Job, pod *corev1.Pod, status *corev1.ContainerStatus) bool {
	exit := status.State.Terminated
	if job.DeletionTimestamp != nil || job.Status.Active != 0 || job.Status.Succeeded != 0 || job.Status.Failed > 1 ||
		(job.Status.Terminating != nil && *job.Status.Terminating > 0) ||
		pod.UID == "" || pod.DeletionTimestamp != nil || pod.Status.Phase != corev1.PodFailed || pod.Status.Reason != "" ||
		status.RestartCount != 0 || status.State.Waiting != nil || status.State.Running != nil ||
		exit.ExitCode != 1 || exit.Signal != 0 || (exit.Reason != "" && exit.Reason != "Error") {
		return false
	}
	failed := false
	for _, condition := range job.Status.Conditions {
		if condition.Status != corev1.ConditionTrue {
			continue
		}
		switch condition.Type {
		case batchv1.JobComplete, batchv1.JobSuccessCriteriaMet:
			return false
		case batchv1.JobFailed, batchv1.JobFailureTarget:
			if condition.Reason != "" && condition.Reason != batchv1.JobReasonBackoffLimitExceeded {
				return false
			}
			failed = failed || condition.Type == batchv1.JobFailed
		}
	}
	return failed
}

type WorkerSpec struct {
	Name                 string
	JobUID               types.UID
	CapacityContext      string
	Namespace            string
	Identity             ManagedIdentity
	Image                string
	Args                 []string
	Env                  []corev1.EnvVar
	ActiveDeadline       time.Duration
	CredentialSecretName string
	CredentialSecretKey  string
	NFSClaimName         string
	ClonePVCName         string
	VerificationPVCName  string
	TargetPVCName        string
	TargetPVCUID         types.UID
}

func BuildWorkerJob(spec WorkerSpec) (*batchv1.Job, error) {
	if spec.Name == "" || spec.Namespace == "" || spec.Image == "" {
		return nil, fmt.Errorf("worker name, namespace, and image are required")
	}
	metadata, err := spec.Identity.metadata()
	if err != nil {
		return nil, err
	}
	if spec.ActiveDeadline <= 0 {
		return nil, fmt.Errorf("worker active deadline must be positive")
	}
	seconds := int64((spec.ActiveDeadline + time.Second - 1) / time.Second)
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
		return nil, fmt.Errorf("worker credential and NFS claim references are required")
	}
	if err := validateWorkerVolumes(spec); err != nil {
		return nil, err
	}
	env := append([]corev1.EnvVar(nil), spec.Env...)
	for _, value := range env {
		if value.Name == "RESTIC_PASSWORD" {
			return nil, fmt.Errorf("RESTIC_PASSWORD is reserved for the managed credential Secret")
		}
	}
	env = append(env, corev1.EnvVar{Name: "RESTIC_PASSWORD", ValueFrom: &corev1.EnvVarSource{SecretKeyRef: &corev1.SecretKeySelector{LocalObjectReference: corev1.LocalObjectReference{Name: credentialName}, Key: credentialKey}}})
	volumes, mounts := workerVolumes(spec, nfsClaim)
	backoff := int32(0)
	job := &batchv1.Job{ObjectMeta: metadata.objectMeta(spec.Name, spec.Namespace), Spec: batchv1.JobSpec{
		BackoffLimit: &backoff, ActiveDeadlineSeconds: &seconds,
		Template: corev1.PodTemplateSpec{ObjectMeta: metav1.ObjectMeta{Labels: copyManagedLabels(metadata.Labels)}, Spec: corev1.PodSpec{
			RestartPolicy: corev1.RestartPolicyNever, Volumes: volumes,
			Containers: []corev1.Container{{Name: WorkerContainerName, Image: spec.Image, ImagePullPolicy: corev1.PullIfNotPresent, Args: append([]string(nil), spec.Args...), Env: env, VolumeMounts: mounts, TerminationMessagePath: run.TerminationLogPath, TerminationMessagePolicy: corev1.TerminationMessageFallbackToLogsOnError}},
		}},
	}}
	if spec.TargetPVCUID != "" {
		if spec.Identity.Operation != run.OperationRestore {
			return nil, fmt.Errorf("only restore workers can pin a restore target")
		}
		job.Spec.Template.Annotations = map[string]string{RestoreTargetUIDAnnotation: string(spec.TargetPVCUID)}
	}
	if spec.CapacityContext != "" {
		if spec.Identity.Operation != run.OperationBackup || !slices.Equal(spec.Args, []string{"backup"}) ||
			spec.VerificationPVCName == "" || !validVerificationContext(spec.CapacityContext) {
			return nil, fmt.Errorf("verification context requires a backup with a verification PVC and a bounded JSON object")
		}
		job.Spec.Template.Annotations = map[string]string{VerificationContextAnnotation: spec.CapacityContext}
	}
	return job, nil
}

func validVerificationContext(value string) bool {
	return len(value) > 0 && len(value) <= 16384 && value[0] == '{' && json.Valid([]byte(value))
}

func validateWorkerVolumes(spec WorkerSpec) error {
	switch spec.Identity.Operation {
	case run.OperationBackup:
		if spec.ClonePVCName == "" || spec.TargetPVCName != "" {
			return fmt.Errorf("backup worker requires a clone PVC and must not mount a restore target")
		}
	case run.OperationRestore:
		if spec.TargetPVCName == "" || spec.TargetPVCName != spec.Identity.SourcePVC || spec.ClonePVCName != "" || spec.VerificationPVCName != "" {
			return fmt.Errorf("restore worker requires only its target PVC")
		}
	default:
		return fmt.Errorf("unsupported worker operation %q", spec.Identity.Operation)
	}
	return nil
}

func workerVolumes(spec WorkerSpec, nfsClaim string) ([]corev1.Volume, []corev1.VolumeMount) {
	volumes := []corev1.Volume{{Name: NFSVolumeName, VolumeSource: corev1.VolumeSource{PersistentVolumeClaim: &corev1.PersistentVolumeClaimVolumeSource{ClaimName: nfsClaim}}}}
	mounts := []corev1.VolumeMount{{Name: NFSVolumeName, MountPath: NFSMountPath}}
	if spec.Identity.Operation == run.OperationBackup {
		volumes = append(volumes, corev1.Volume{Name: CloneVolumeName, VolumeSource: corev1.VolumeSource{PersistentVolumeClaim: &corev1.PersistentVolumeClaimVolumeSource{ClaimName: spec.ClonePVCName, ReadOnly: true}}})
		mounts = append(mounts, corev1.VolumeMount{Name: CloneVolumeName, MountPath: CloneMountPath, ReadOnly: true})
		if spec.VerificationPVCName != "" {
			volumes = append(volumes, corev1.Volume{Name: VerificationVolumeName, VolumeSource: corev1.VolumeSource{PersistentVolumeClaim: &corev1.PersistentVolumeClaimVolumeSource{ClaimName: spec.VerificationPVCName}}})
			mounts = append(mounts, corev1.VolumeMount{Name: VerificationVolumeName, MountPath: VerificationMountPath})
		}
	} else {
		volumes = append(volumes, corev1.Volume{Name: RestoreVolumeName, VolumeSource: corev1.VolumeSource{PersistentVolumeClaim: &corev1.PersistentVolumeClaimVolumeSource{ClaimName: spec.TargetPVCName}}})
		mounts = append(mounts, corev1.VolumeMount{Name: RestoreVolumeName, MountPath: RestoreMountPath})
	}
	return volumes, mounts
}

// A denied GET after AlreadyExists leaves the object unobserved. Only a
// refusal of the create request itself can conclude preparation failed.
type createError struct{ error }

func (e *createError) Unwrap() error { return e.error }

func IsCreateRefused(err error) bool {
	var create *createError
	return errors.As(err, &create) && (apierrors.IsForbidden(create) || apierrors.IsInvalid(create) || apierrors.IsBadRequest(create))
}

func (c *Client) CreateWorker(ctx context.Context, spec WorkerSpec) (*batchv1.Job, error) {
	if spec.JobUID != "" {
		return nil, fmt.Errorf("cannot create a worker with a pinned Job UID")
	}
	expected, err := BuildWorkerJob(spec)
	if err != nil {
		return nil, err
	}
	jobs := c.typed.BatchV1().Jobs(spec.Namespace)
	created, err := jobs.Create(ctx, expected, metav1.CreateOptions{})
	if err == nil {
		return created, nil
	}
	if !apierrors.IsAlreadyExists(err) {
		return nil, &createError{fmt.Errorf("create worker Job %s/%s: %w", spec.Namespace, spec.Name, err)}
	}
	existing, err := jobs.Get(ctx, spec.Name, metav1.GetOptions{})
	if err != nil {
		return nil, fmt.Errorf("get existing worker Job %s/%s: %w", spec.Namespace, spec.Name, err)
	}
	if err := validateManagedObject(existing, spec.Identity.Instance, &spec.Identity); err != nil {
		return nil, fmt.Errorf("worker Job collision %s/%s was left untouched: %w", spec.Namespace, spec.Name, err)
	}
	if err := validateWorkerJobCompatibility(existing, expected); err != nil {
		return nil, fmt.Errorf("managed worker Job %s/%s has incompatible immutable configuration and was left untouched: %w", spec.Namespace, spec.Name, err)
	}
	return existing, nil
}

// AssertWorkerAbsent guards recovery that has no observed Job result to
// consume. A worker that appeared after inventory must survive for recovery.
func (c *Client) AssertWorkerAbsent(ctx context.Context, namespace, name string, identity ManagedIdentity) error {
	metadata, err := identity.metadata()
	if err != nil {
		return err
	}
	_, err = c.typed.BatchV1().Jobs(namespace).Get(ctx, name, metav1.GetOptions{})
	if !apierrors.IsNotFound(err) {
		if err != nil {
			return fmt.Errorf("check worker Job %s/%s before recovery cleanup: %w", namespace, name, err)
		}
		return fmt.Errorf("worker Job %s/%s appeared during recovery", namespace, name)
	}
	expected := &batchv1.Job{ObjectMeta: metadata.objectMeta(name, namespace)}
	_, err = c.pinnedWorkerPod(ctx, expected, "")
	return err
}

// DeleteManagedWorker checks both identities before deleting the Job and
// its Pod. Deleting the Job first prevents the controller from replacing
// the Pod. Cleanup of mounted claims must wait for the Pod to disappear.
func (c *Client) DeleteManagedWorker(ctx context.Context, namespace, name string, identity ManagedIdentity, interval time.Duration) error {
	return c.deleteManagedWorker(ctx, namespace, name, identity, "", "", interval)
}

// DeleteObservedWorker only cleans the Job and Pod that supplied a result.
func (c *Client) DeleteObservedWorker(ctx context.Context, worker ManagedWorker, interval time.Duration) error {
	if worker.Job == nil || worker.Job.UID == "" || !worker.Terminal {
		return fmt.Errorf("cleanup requires an exact terminal worker")
	}
	return c.deleteManagedWorker(ctx, worker.Job.Namespace, worker.Job.Name, worker.Identity, worker.Job.UID, worker.PodUID, interval)
}

func (c *Client) deleteManagedWorker(ctx context.Context, namespace, name string, identity ManagedIdentity, expectedJob, expectedPod types.UID, interval time.Duration) error {
	if interval <= 0 {
		return fmt.Errorf("managed worker deletion wait interval must be positive")
	}
	jobs := c.typed.BatchV1().Jobs(namespace)
	job, err := jobs.Get(ctx, name, metav1.GetOptions{})
	if apierrors.IsNotFound(err) {
		if err := c.assertNoActivePodForMissingWorkerJob(ctx, namespace, name, identity); err != nil {
			return err
		}
		return nil
	}
	if err != nil {
		return fmt.Errorf("get managed worker Job %s/%s before deletion: %w", namespace, name, err)
	}
	if expectedJob != "" && job.UID != expectedJob {
		return fmt.Errorf("managed worker Job %s/%s was replaced before cleanup", namespace, name)
	}
	if err := validateManagedObject(job, identity.Instance, &identity); err != nil {
		return fmt.Errorf("refuse to delete managed worker Job %s/%s: %w", namespace, name, err)
	}
	pod, err := c.exactWorkerPod(ctx, job)
	if err != nil {
		return fmt.Errorf("preflight Pod for managed worker Job %s/%s: %w", namespace, name, err)
	}
	if expectedPod != "" && pod.UID != expectedPod {
		return fmt.Errorf("managed worker Pod %s/%s was replaced before cleanup", namespace, pod.Name)
	}
	if err := validateManagedObject(pod, identity.Instance, &identity); err != nil {
		return fmt.Errorf("refuse to delete managed worker Pod %s/%s: %w", namespace, pod.Name, err)
	}
	jobUID := job.UID
	foreground := metav1.DeletePropagationForeground
	if err := jobs.Delete(ctx, name, metav1.DeleteOptions{Preconditions: &metav1.Preconditions{UID: &jobUID}, PropagationPolicy: &foreground}); err != nil && !apierrors.IsNotFound(err) {
		return fmt.Errorf("delete managed worker Job %s/%s: %w", namespace, name, err)
	}
	podUID := pod.UID
	if err := c.typed.CoreV1().Pods(namespace).Delete(ctx, pod.Name, metav1.DeleteOptions{Preconditions: &metav1.Preconditions{UID: &podUID}}); err != nil && !apierrors.IsNotFound(err) {
		return fmt.Errorf("delete managed worker Pod %s/%s: %w", namespace, pod.Name, err)
	}
	return managedPoll(ctx, interval, func() (bool, error) {
		remaining, err := c.typed.CoreV1().Pods(namespace).Get(ctx, pod.Name, metav1.GetOptions{})
		if apierrors.IsNotFound(err) {
			return true, nil
		}
		if err != nil {
			return false, fmt.Errorf("get managed worker Pod %s/%s while waiting for deletion: %w", namespace, pod.Name, err)
		}
		if remaining.UID != podUID {
			return false, fmt.Errorf("managed worker Pod %s/%s was replaced while waiting for deletion", namespace, pod.Name)
		}
		return false, nil
	})
}

func (c *Client) assertNoActivePodForMissingWorkerJob(ctx context.Context, namespace, name string, identity ManagedIdentity) error {
	if _, err := identity.metadata(); err != nil {
		return err
	}
	pods, err := c.typed.CoreV1().Pods(namespace).List(ctx, metav1.ListOptions{LabelSelector: stableSelector(identity.Instance)})
	if err != nil {
		return fmt.Errorf("list Pods before missing worker Job deletion: %w", err)
	}
	for index := range pods.Items {
		pod := &pods.Items[index]
		if pod.GetLabels()[run.LabelRunID] != string(identity.RunID) {
			continue
		}
		return fmt.Errorf("refuse missing worker Job %s/%s deletion: Pod %s still carries run ID %q", namespace, name, pod.Name, identity.RunID)
	}
	return nil
}

type SnapshotSpec struct {
	Name          string
	Namespace     string
	Identity      ManagedIdentity
	SourcePVCName string
	SnapshotClass string
}

func BuildManagedVolumeSnapshot(spec SnapshotSpec) (*unstructured.Unstructured, error) {
	if spec.Name == "" || spec.Namespace == "" || spec.SourcePVCName == "" || spec.SnapshotClass == "" {
		return nil, fmt.Errorf("snapshot name, namespace, source PVC, and snapshot class are required")
	}
	if spec.Identity.Operation != run.OperationBackup {
		return nil, fmt.Errorf("VolumeSnapshot must belong to a backup run")
	}
	if spec.SourcePVCName != spec.Identity.SourcePVC {
		return nil, fmt.Errorf("VolumeSnapshot source PVC %q does not match backup run source PVC %q", spec.SourcePVCName, spec.Identity.SourcePVC)
	}
	metadata, err := spec.Identity.metadata()
	if err != nil {
		return nil, err
	}
	labels := make(map[string]any, len(metadata.Labels))
	for key, value := range metadata.Labels {
		labels[key] = value
	}
	return &unstructured.Unstructured{Object: map[string]any{"apiVersion": "snapshot.storage.k8s.io/v1", "kind": "VolumeSnapshot", "metadata": map[string]any{"name": spec.Name, "namespace": spec.Namespace, "labels": labels}, "spec": map[string]any{"source": map[string]any{"persistentVolumeClaimName": spec.SourcePVCName}, "volumeSnapshotClassName": spec.SnapshotClass}}}, nil
}

func (c *Client) CreateManagedVolumeSnapshot(ctx context.Context, expected *unstructured.Unstructured, identity ManagedIdentity) error {
	if c.dynamic == nil {
		return fmt.Errorf("dynamic Kubernetes client is required for VolumeSnapshots")
	}
	if expected == nil {
		return fmt.Errorf("expected VolumeSnapshot is required")
	}
	if err := validateManagedObject(expected, identity.Instance, &identity); err != nil {
		return err
	}
	resources := c.dynamic.Resource(volumeSnapshotGVR).Namespace(expected.GetNamespace())
	if _, err := resources.Create(ctx, expected, metav1.CreateOptions{}); err == nil {
		return nil
	} else if !apierrors.IsAlreadyExists(err) {
		return fmt.Errorf("create VolumeSnapshot %s/%s: %w", expected.GetNamespace(), expected.GetName(), err)
	}
	existing, err := resources.Get(ctx, expected.GetName(), metav1.GetOptions{})
	if err != nil {
		return fmt.Errorf("get existing VolumeSnapshot %s/%s: %w", expected.GetNamespace(), expected.GetName(), err)
	}
	if err := validateManagedObject(existing, identity.Instance, &identity); err != nil {
		return fmt.Errorf("VolumeSnapshot collision %s/%s was left untouched: %w", expected.GetNamespace(), expected.GetName(), err)
	}
	if !apiequality.Semantic.DeepEqual(existing.Object["spec"], expected.Object["spec"]) {
		return fmt.Errorf("managed VolumeSnapshot %s/%s has incompatible immutable configuration and was left untouched", expected.GetNamespace(), expected.GetName())
	}
	return nil
}

type ManagedPVCSpec struct {
	Name            string
	SourcePVC       *corev1.PersistentVolumeClaim
	Identity        ManagedIdentity
	StorageCapacity apiresource.Quantity
	SnapshotName    string
	Verification    bool
}

func BuildManagedPVC(spec ManagedPVCSpec) (*corev1.PersistentVolumeClaim, error) {
	if spec.Name == "" || spec.SourcePVC == nil {
		return nil, fmt.Errorf("managed PVC name and source PVC are required")
	}
	if spec.Identity.Operation != run.OperationBackup {
		return nil, fmt.Errorf("managed clone or verification PVC must belong to a backup run")
	}
	if spec.SourcePVC.Name != spec.Identity.SourcePVC {
		return nil, fmt.Errorf("managed PVC source %q does not match backup run source PVC %q", spec.SourcePVC.Name, spec.Identity.SourcePVC)
	}
	if spec.Verification == (spec.SnapshotName != "") {
		return nil, fmt.Errorf("clone requires a snapshot and verification PVC must not have one")
	}
	if spec.StorageCapacity.Sign() <= 0 {
		return nil, fmt.Errorf("managed clone or verification PVC storage capacity must be positive")
	}
	metadata, err := spec.Identity.metadata()
	if err != nil {
		return nil, err
	}
	mode := corev1.PersistentVolumeFilesystem
	if spec.SourcePVC.Spec.VolumeMode != nil {
		mode = *spec.SourcePVC.Spec.VolumeMode
	}
	capacity := spec.StorageCapacity.DeepCopy()
	pvc := &corev1.PersistentVolumeClaim{ObjectMeta: metadata.objectMeta(spec.Name, spec.SourcePVC.Namespace), Spec: corev1.PersistentVolumeClaimSpec{AccessModes: slices.Clone(spec.SourcePVC.Spec.AccessModes), Resources: corev1.VolumeResourceRequirements{Requests: corev1.ResourceList{corev1.ResourceStorage: capacity}}, VolumeMode: &mode}}
	if spec.SourcePVC.Spec.StorageClassName != nil {
		value := *spec.SourcePVC.Spec.StorageClassName
		pvc.Spec.StorageClassName = &value
	}
	if !spec.Verification {
		pvc.Spec.DataSource = &corev1.TypedLocalObjectReference{APIGroup: managedStringPointer("snapshot.storage.k8s.io"), Kind: "VolumeSnapshot", Name: spec.SnapshotName}
	}
	return pvc, nil
}

func (c *Client) CreateManagedPVC(ctx context.Context, expected *corev1.PersistentVolumeClaim, identity ManagedIdentity) error {
	_, err := c.createManagedPVC(ctx, expected, identity)
	return err
}

func (c *Client) createManagedPVC(ctx context.Context, expected *corev1.PersistentVolumeClaim, identity ManagedIdentity) (*corev1.PersistentVolumeClaim, error) {
	if expected == nil {
		return nil, fmt.Errorf("expected PVC is required")
	}
	if err := validateManagedObject(expected, identity.Instance, &identity); err != nil {
		return nil, err
	}
	claims := c.typed.CoreV1().PersistentVolumeClaims(expected.Namespace)
	pvc, err := claims.Create(ctx, expected, metav1.CreateOptions{})
	if apierrors.IsAlreadyExists(err) {
		pvc, err = claims.Get(ctx, expected.Name, metav1.GetOptions{})
		if err != nil {
			return nil, fmt.Errorf("get existing managed PVC %s/%s: %w", expected.Namespace, expected.Name, err)
		}
	} else if err != nil {
		return nil, &createError{fmt.Errorf("create managed PVC %s/%s: %w", expected.Namespace, expected.Name, err)}
	}
	if pvc.DeletionTimestamp != nil {
		return nil, fmt.Errorf("managed PVC %s/%s is terminating", expected.Namespace, expected.Name)
	}
	if err := validateManagedPVCSpec(pvc, expected, identity); err != nil {
		return nil, fmt.Errorf("managed PVC %s/%s was left untouched: %w", expected.Namespace, expected.Name, err)
	}
	return pvc, nil
}

func (c *Client) WaitForManagedPVCBound(ctx context.Context, namespace, name string, identity ManagedIdentity, interval time.Duration) error {
	if interval <= 0 {
		return fmt.Errorf("managed PVC wait interval must be positive")
	}
	return managedPoll(ctx, interval, func() (bool, error) {
		pvc, err := c.typed.CoreV1().PersistentVolumeClaims(namespace).Get(ctx, name, metav1.GetOptions{})
		if err != nil {
			return false, fmt.Errorf("get managed PVC %s/%s while waiting: %w", namespace, name, err)
		}
		if err := validateManagedObject(pvc, identity.Instance, &identity); err != nil {
			return false, fmt.Errorf("managed PVC %s/%s changed while waiting: %w", namespace, name, err)
		}
		if pvc.DeletionTimestamp != nil {
			return false, fmt.Errorf("managed PVC %s/%s is terminating", namespace, name)
		}
		return pvc.Status.Phase == corev1.ClaimBound, nil
	})
}

func (c *Client) DeleteManagedPVC(ctx context.Context, namespace, name string, identity ManagedIdentity) error {
	claims := c.typed.CoreV1().PersistentVolumeClaims(namespace)
	pvc, err := claims.Get(ctx, name, metav1.GetOptions{})
	if apierrors.IsNotFound(err) {
		return nil
	}
	if err != nil {
		return fmt.Errorf("get managed PVC %s/%s before deletion: %w", namespace, name, err)
	}
	if err := validateManagedObject(pvc, identity.Instance, &identity); err != nil {
		return fmt.Errorf("refuse to delete managed PVC %s/%s: %w", namespace, name, err)
	}
	uid := pvc.UID
	if err := claims.Delete(ctx, name, metav1.DeleteOptions{Preconditions: &metav1.Preconditions{UID: &uid}}); err != nil && !apierrors.IsNotFound(err) {
		return fmt.Errorf("delete managed PVC %s/%s: %w", namespace, name, err)
	}
	return nil
}

func (c *Client) DeleteManagedVolumeSnapshot(ctx context.Context, namespace, name string, identity ManagedIdentity) error {
	if c.dynamic == nil {
		return fmt.Errorf("dynamic Kubernetes client is required for VolumeSnapshots")
	}
	resources := c.dynamic.Resource(volumeSnapshotGVR).Namespace(namespace)
	snapshot, err := resources.Get(ctx, name, metav1.GetOptions{})
	if apierrors.IsNotFound(err) {
		return nil
	}
	if err != nil {
		return fmt.Errorf("get VolumeSnapshot %s/%s before deletion: %w", namespace, name, err)
	}
	if err := validateManagedObject(snapshot, identity.Instance, &identity); err != nil {
		return fmt.Errorf("refuse to delete VolumeSnapshot %s/%s: %w", namespace, name, err)
	}
	uid := snapshot.GetUID()
	if err := resources.Delete(ctx, name, metav1.DeleteOptions{Preconditions: &metav1.Preconditions{UID: &uid}}); err != nil && !apierrors.IsNotFound(err) {
		return fmt.Errorf("delete VolumeSnapshot %s/%s: %w", namespace, name, err)
	}
	return nil
}

func (c *Client) WaitForManagedVolumeSnapshotReady(ctx context.Context, namespace, name string, identity ManagedIdentity, interval time.Duration) error {
	if c.dynamic == nil {
		return fmt.Errorf("dynamic Kubernetes client is required for VolumeSnapshots")
	}
	if interval <= 0 {
		return fmt.Errorf("VolumeSnapshot wait interval must be positive")
	}
	return managedPoll(ctx, interval, func() (bool, error) {
		snapshot, err := c.dynamic.Resource(volumeSnapshotGVR).Namespace(namespace).Get(ctx, name, metav1.GetOptions{})
		if err != nil {
			return false, fmt.Errorf("get managed VolumeSnapshot %s/%s while waiting: %w", namespace, name, err)
		}
		if err := validateManagedObject(snapshot, identity.Instance, &identity); err != nil {
			return false, fmt.Errorf("managed VolumeSnapshot %s/%s changed while waiting: %w", namespace, name, err)
		}
		ready, found, err := unstructured.NestedBool(snapshot.Object, "status", "readyToUse")
		if err != nil {
			return false, fmt.Errorf("read managed VolumeSnapshot %s/%s ready status: %w", namespace, name, err)
		}
		if found && ready {
			return true, nil
		}
		if message, found, _ := unstructured.NestedString(snapshot.Object, "status", "error", "message"); found && message != "" {
			return false, fmt.Errorf("managed VolumeSnapshot %s/%s reported error: %s", namespace, name, message)
		}
		return false, nil
	})
}

func (c *Client) AssertPVCUnmounted(ctx context.Context, namespace, claimName string) error {
	active, err := c.activePodMountingPVC(ctx, namespace, claimName)
	if err != nil {
		return err
	}
	if active {
		return fmt.Errorf("non-terminal Pod mounts PVC %s/%s", namespace, claimName)
	}
	return nil
}

// CreateManagedCredentialSecret creates a namespace-local copy of the source
// password or rotates its value. It never adopts an unmanaged collision.
func (c *Client) CreateManagedCredentialSecret(ctx context.Context, namespace, instance, password string) error {
	if password == "" {
		return fmt.Errorf("managed credential password is required")
	}
	metadata, err := StableMetadata(instance)
	if err != nil {
		return err
	}
	expected := &corev1.Secret{ObjectMeta: metadata.objectMeta(ManagedCredentialSecretName, namespace), Type: corev1.SecretTypeOpaque, Data: map[string][]byte{ManagedCredentialSecretKey: []byte(password)}}
	secrets := c.typed.CoreV1().Secrets(namespace)
	if _, err := secrets.Create(ctx, expected, metav1.CreateOptions{}); err == nil {
		return nil
	} else if !apierrors.IsAlreadyExists(err) {
		return fmt.Errorf("create managed credential Secret %s/%s: %w", namespace, expected.Name, err)
	}
	existing, err := secrets.Get(ctx, expected.Name, metav1.GetOptions{})
	if err != nil {
		return fmt.Errorf("get managed credential Secret %s/%s: %w", namespace, expected.Name, err)
	}
	if err := validateManagedObject(existing, instance, nil); err != nil {
		return fmt.Errorf("managed credential Secret collision %s/%s was left untouched: %w", namespace, expected.Name, err)
	}
	if existing.Type != corev1.SecretTypeOpaque {
		return fmt.Errorf("managed credential Secret %s/%s has incompatible type and was left untouched", namespace, expected.Name)
	}
	if apiequality.Semantic.DeepEqual(existing.Data, expected.Data) {
		return nil
	}
	if existing.Immutable != nil && *existing.Immutable {
		return fmt.Errorf("managed credential Secret %s/%s is immutable and cannot be updated", namespace, expected.Name)
	}
	updated := existing.DeepCopy()
	updated.Data = expected.Data
	updated.Labels = expected.Labels
	if _, err := secrets.Update(ctx, updated, metav1.UpdateOptions{}); err != nil {
		return fmt.Errorf("update managed credential Secret %s/%s: %w", namespace, expected.Name, err)
	}
	return nil
}

type ManagedNFSInfrastructureSpec struct {
	Namespace string
	Instance  string
	Server    string
	Share     string
	CSIDriver string
}

func ManagedNFSPVName(namespace string) string {
	name := managedNFSPVNamePrefix + namespace
	if len(name) <= 63 {
		return name
	}
	sum := sha256.Sum256([]byte(name))
	return name[:50] + "-" + hex.EncodeToString(sum[:6])
}

func BuildManagedNFSInfrastructure(spec ManagedNFSInfrastructureSpec) (*corev1.PersistentVolume, *corev1.PersistentVolumeClaim, error) {
	if spec.Namespace == "" || spec.Server == "" || spec.Share == "" || spec.CSIDriver == "" {
		return nil, nil, fmt.Errorf("NFS namespace, server, share, and CSI driver are required")
	}
	if len(validation.IsDNS1123Label(spec.Namespace)) != 0 {
		return nil, nil, fmt.Errorf("NFS namespace must be a Kubernetes namespace name")
	}
	metadata, err := StableMetadata(spec.Instance)
	if err != nil {
		return nil, nil, err
	}
	pvName := ManagedNFSPVName(spec.Namespace)
	mode := corev1.PersistentVolumeFilesystem
	storageClass := "manual"
	pv := &corev1.PersistentVolume{ObjectMeta: metadata.objectMeta(pvName, ""), Spec: corev1.PersistentVolumeSpec{Capacity: corev1.ResourceList{corev1.ResourceStorage: apiresource.MustParse(managedNFSCapacity)}, AccessModes: []corev1.PersistentVolumeAccessMode{corev1.ReadWriteMany}, PersistentVolumeReclaimPolicy: corev1.PersistentVolumeReclaimRetain, StorageClassName: storageClass, VolumeMode: &mode, ClaimRef: &corev1.ObjectReference{Namespace: spec.Namespace, Name: ManagedNFSClaimName}, PersistentVolumeSource: corev1.PersistentVolumeSource{CSI: &corev1.CSIPersistentVolumeSource{Driver: spec.CSIDriver, VolumeHandle: pvName, VolumeAttributes: map[string]string{"server": spec.Server, "share": spec.Share}}}}}
	pv.Labels[run.LabelNamespace] = spec.Namespace
	pvc := &corev1.PersistentVolumeClaim{ObjectMeta: metadata.objectMeta(ManagedNFSClaimName, spec.Namespace), Spec: corev1.PersistentVolumeClaimSpec{AccessModes: []corev1.PersistentVolumeAccessMode{corev1.ReadWriteMany}, Resources: corev1.VolumeResourceRequirements{Requests: corev1.ResourceList{corev1.ResourceStorage: apiresource.MustParse(managedNFSCapacity)}}, StorageClassName: &storageClass, VolumeName: pvName, VolumeMode: &mode}}
	return pv, pvc, nil
}

// EnsureManagedNFSInfrastructure only adds a missing namespace label after
// validating the existing pair. It never repairs a binding or a partial pair.
func (c *Client) EnsureManagedNFSInfrastructure(ctx context.Context, expectedPV *corev1.PersistentVolume, expectedPVC *corev1.PersistentVolumeClaim, instance string) error {
	if expectedPV == nil || expectedPVC == nil {
		return fmt.Errorf("managed NFS PV and PVC are required")
	}
	if err := validateManagedNFSExpected(expectedPV, expectedPVC, instance); err != nil {
		return err
	}
	volumes := c.typed.CoreV1().PersistentVolumes()
	claims := c.typed.CoreV1().PersistentVolumeClaims(expectedPVC.Namespace)
	pv, pvErr := volumes.Get(ctx, expectedPV.Name, metav1.GetOptions{})
	pvc, pvcErr := claims.Get(ctx, expectedPVC.Name, metav1.GetOptions{})
	if pvErr != nil && !apierrors.IsNotFound(pvErr) {
		return fmt.Errorf("get NFS PV %s: %w", expectedPV.Name, pvErr)
	}
	if pvcErr != nil && !apierrors.IsNotFound(pvcErr) {
		return fmt.Errorf("get NFS PVC %s/%s: %w", expectedPVC.Namespace, expectedPVC.Name, pvcErr)
	}
	if apierrors.IsNotFound(pvErr) != apierrors.IsNotFound(pvcErr) {
		if apierrors.IsNotFound(pvErr) {
			c.logger.Error("managed NFS PV is missing", "namespace", expectedPVC.Namespace, "pv", expectedPV.Name)
		}
		if apierrors.IsNotFound(pvcErr) {
			c.logger.Error("managed NFS PVC is missing", "namespace", expectedPVC.Namespace, "pvc", expectedPVC.Name)
		}
		return fmt.Errorf("managed NFS infrastructure is partial; run explicit cleanup before recreating it")
	}
	if !apierrors.IsNotFound(pvErr) {
		if err := validateManagedNFSExisting(pv, pvc, expectedPV, expectedPVC, instance); err != nil {
			return err
		}
		return c.ensurePVNamespaceLabel(ctx, pv, expectedPVC.Namespace)
	}
	if _, err := volumes.Create(ctx, expectedPV, metav1.CreateOptions{}); err != nil {
		if apierrors.IsAlreadyExists(err) {
			return fmt.Errorf("managed NFS PV %s appeared concurrently; retry to validate it", expectedPV.Name)
		}
		return fmt.Errorf("create managed NFS PV %s: %w", expectedPV.Name, err)
	}
	if _, err := claims.Create(ctx, expectedPVC, metav1.CreateOptions{}); err != nil {
		return fmt.Errorf("create managed NFS PVC %s/%s: %w; explicit cleanup is required before retry", expectedPVC.Namespace, expectedPVC.Name, err)
	}
	return nil
}

func validateManagedNFSExpected(pv *corev1.PersistentVolume, pvc *corev1.PersistentVolumeClaim, instance string) error {
	if err := validateManagedObject(pv, instance, nil); err != nil {
		return err
	}
	if err := validateManagedObject(pvc, instance, nil); err != nil {
		return err
	}
	if !validPVClaimRef(pv.Spec.ClaimRef) || pv.Spec.ClaimRef.Namespace != pvc.Namespace || pv.Spec.ClaimRef.Name != pvc.Name || pvc.Spec.VolumeName != pv.Name {
		return fmt.Errorf("managed NFS PV/PVC pair relationship is invalid")
	}
	return nil
}

func validateManagedNFSExisting(pv *corev1.PersistentVolume, pvc *corev1.PersistentVolumeClaim, expectedPV *corev1.PersistentVolume, expectedPVC *corev1.PersistentVolumeClaim, instance string) error {
	if err := validateManagedNFSExpected(pv, pvc, instance); err != nil {
		return fmt.Errorf("managed NFS collision was left untouched: %w", err)
	}
	if !compatibleManagedNFSConfiguration(pv, pvc, expectedPV, expectedPVC) {
		return fmt.Errorf("managed NFS infrastructure conflicts with configured immutable state and was left untouched; run explicit cleanup before recreating it")
	}
	return nil
}

// compatibleManagedNFSConfiguration compares the configured NFS export and
// static pair relationship rather than API-defaulted or unrelated fields. A
// claim UID must match the current PVC when Kubernetes has filled it in; a
// mismatch is a conflict this facade neither adopts nor repairs.
func compatibleManagedNFSConfiguration(actualPV *corev1.PersistentVolume, actualPVC *corev1.PersistentVolumeClaim, expectedPV *corev1.PersistentVolume, expectedPVC *corev1.PersistentVolumeClaim) bool {
	actualCSI, expectedCSI := actualPV.Spec.CSI, expectedPV.Spec.CSI
	if actualCSI == nil || expectedCSI == nil || actualCSI.Driver != expectedCSI.Driver || actualCSI.VolumeHandle != expectedCSI.VolumeHandle || actualCSI.VolumeAttributes["server"] != expectedCSI.VolumeAttributes["server"] || actualCSI.VolumeAttributes["share"] != expectedCSI.VolumeAttributes["share"] {
		return false
	}
	if actualPV.Spec.PersistentVolumeReclaimPolicy != corev1.PersistentVolumeReclaimRetain || actualPV.Spec.StorageClassName != expectedPV.Spec.StorageClassName || !slices.Equal(actualPV.Spec.AccessModes, expectedPV.Spec.AccessModes) || !sameVolumeMode(actualPV.Spec.VolumeMode, expectedPV.Spec.VolumeMode) {
		return false
	}
	actualSize, actualSet := actualPV.Spec.Capacity[corev1.ResourceStorage]
	expectedSize, expectedSet := expectedPV.Spec.Capacity[corev1.ResourceStorage]
	if actualSet != expectedSet || (actualSet && actualSize.Cmp(expectedSize) != 0) {
		return false
	}
	if actualPV.Spec.ClaimRef == nil || actualPV.Spec.ClaimRef.Namespace != expectedPVC.Namespace || actualPV.Spec.ClaimRef.Name != expectedPVC.Name || (actualPV.Spec.ClaimRef.UID != "" && actualPV.Spec.ClaimRef.UID != actualPVC.UID) || actualPVC.Spec.VolumeName != expectedPV.Name || actualPVC.Spec.StorageClassName == nil || expectedPVC.Spec.StorageClassName == nil || *actualPVC.Spec.StorageClassName != *expectedPVC.Spec.StorageClassName || !slices.Equal(actualPVC.Spec.AccessModes, expectedPVC.Spec.AccessModes) || !sameVolumeMode(actualPVC.Spec.VolumeMode, expectedPVC.Spec.VolumeMode) {
		return false
	}
	actualRequest, actualRequestSet := actualPVC.Spec.Resources.Requests[corev1.ResourceStorage]
	expectedRequest, expectedRequestSet := expectedPVC.Spec.Resources.Requests[corev1.ResourceStorage]
	return actualRequestSet == expectedRequestSet && (!actualRequestSet || actualRequest.Cmp(expectedRequest) == 0)
}

func sameVolumeMode(left, right *corev1.PersistentVolumeMode) bool {
	if left == nil || right == nil {
		return left == right
	}
	return *left == *right
}

// CleanupManagedInstallation deletes only label-selected ephemeral workers and
// stable infrastructure. It rechecks stable labels immediately before every
// deletion and intentionally leaves repository data on the NFS volume
// untouched. Stable-only CronJob-derived orchestrator Jobs and Pods are not
// workers and are preserved. Active mounts protect stable NFS claims and
// their volumes. Only PVs with a claim reference in this namespace qualify.
func (c *Client) CleanupManagedInstallation(ctx context.Context, namespace, instance string) error {
	if _, err := StableMetadata(instance); err != nil {
		return err
	}
	selector := stableSelector(instance)
	jobs, err := c.typed.BatchV1().Jobs(namespace).List(ctx, metav1.ListOptions{LabelSelector: selector})
	if err != nil {
		return fmt.Errorf("list managed Jobs for cleanup: %w", err)
	}
	for index := range jobs.Items {
		if !hasEphemeralRunID(jobs.Items[index].GetLabels()) {
			continue
		}
		if err := c.deleteStableLabeledJob(ctx, namespace, jobs.Items[index].Name, instance); err != nil {
			return err
		}
	}
	pods, err := c.typed.CoreV1().Pods(namespace).List(ctx, metav1.ListOptions{LabelSelector: selector})
	if err != nil {
		return fmt.Errorf("list managed Pods for cleanup: %w", err)
	}
	for index := range pods.Items {
		if !hasEphemeralRunID(pods.Items[index].GetLabels()) {
			continue
		}
		if err := c.deleteStableLabeledPod(ctx, namespace, pods.Items[index].Name, instance); err != nil {
			return err
		}
	}
	claims, err := c.typed.CoreV1().PersistentVolumeClaims(namespace).List(ctx, metav1.ListOptions{LabelSelector: selector})
	if err != nil {
		return fmt.Errorf("list managed PVCs for cleanup: %w", err)
	}
	for index := range claims.Items {
		if claims.Items[index].Labels[run.LabelRunID] != "" {
			if _, err := c.deleteStableLabeledPVC(ctx, namespace, claims.Items[index].Name, instance, false); err != nil {
				return err
			}
		}
	}
	if c.dynamic == nil {
		return fmt.Errorf("dynamic Kubernetes client is required for VolumeSnapshot cleanup")
	}
	snapshots, err := c.dynamic.Resource(volumeSnapshotGVR).Namespace(namespace).List(ctx, metav1.ListOptions{LabelSelector: selector})
	if err != nil {
		return fmt.Errorf("list managed VolumeSnapshots for cleanup: %w", err)
	}
	for index := range snapshots.Items {
		if err := c.deleteStableLabeledSnapshot(ctx, namespace, snapshots.Items[index].GetName(), instance); err != nil {
			return err
		}
	}
	secrets, err := c.typed.CoreV1().Secrets(namespace).List(ctx, metav1.ListOptions{LabelSelector: selector})
	if err != nil {
		return fmt.Errorf("list managed Secrets for cleanup: %w", err)
	}
	for index := range secrets.Items {
		if err := c.deleteStableLabeledSecret(ctx, namespace, secrets.Items[index].Name, instance); err != nil {
			return err
		}
	}
	claims, err = c.typed.CoreV1().PersistentVolumeClaims(namespace).List(ctx, metav1.ListOptions{LabelSelector: selector})
	if err != nil {
		return fmt.Errorf("relist managed PVCs for NFS cleanup: %w", err)
	}
	protectedPVs := make(map[string]struct{})
	for index := range claims.Items {
		if claims.Items[index].Labels[run.LabelRunID] == "" {
			preserved, err := c.deleteStableLabeledPVC(ctx, namespace, claims.Items[index].Name, instance, true)
			if err != nil {
				return err
			}
			if preserved && claims.Items[index].Spec.VolumeName != "" {
				protectedPVs[claims.Items[index].Spec.VolumeName] = struct{}{}
			}
		}
	}
	pvSelector := selector + "," + run.LabelNamespace + "=" + namespace
	pvs, err := c.typed.CoreV1().PersistentVolumes().List(ctx, metav1.ListOptions{LabelSelector: pvSelector})
	if err != nil {
		return fmt.Errorf("list managed PVs for cleanup: %w", err)
	}
	for index := range pvs.Items {
		pv := &pvs.Items[index]
		if _, protected := protectedPVs[pv.Name]; protected || !c.pvInCleanupScope(pv, namespace) {
			continue
		}
		if err := c.deleteStableLabeledPV(ctx, namespace, pv.Name, instance); err != nil {
			return err
		}
	}
	return nil
}

func (c *Client) deleteStableLabeledPod(ctx context.Context, namespace, name, instance string) error {
	pod, err := c.typed.CoreV1().Pods(namespace).Get(ctx, name, metav1.GetOptions{})
	if apierrors.IsNotFound(err) {
		return nil
	}
	if err != nil {
		return err
	}
	if err := validateManagedObject(pod, instance, nil); err != nil {
		return fmt.Errorf("refuse cleanup Pod %s/%s: %w", namespace, name, err)
	}
	uid := pod.UID
	if err := c.typed.CoreV1().Pods(namespace).Delete(ctx, name, metav1.DeleteOptions{Preconditions: &metav1.Preconditions{UID: &uid}}); err != nil && !apierrors.IsNotFound(err) {
		return err
	}
	return nil
}

func (c *Client) deleteStableLabeledJob(ctx context.Context, namespace, name, instance string) error {
	job, err := c.typed.BatchV1().Jobs(namespace).Get(ctx, name, metav1.GetOptions{})
	if apierrors.IsNotFound(err) {
		return nil
	}
	if err != nil {
		return err
	}
	if err := validateManagedObject(job, instance, nil); err != nil {
		return fmt.Errorf("refuse cleanup Job %s/%s: %w", namespace, name, err)
	}
	uid := job.UID
	if err := c.typed.BatchV1().Jobs(namespace).Delete(ctx, name, metav1.DeleteOptions{Preconditions: &metav1.Preconditions{UID: &uid}}); err != nil && !apierrors.IsNotFound(err) {
		return err
	}
	return nil
}

func (c *Client) deleteStableLabeledPVC(ctx context.Context, namespace, name, instance string, preserveActiveMount bool) (bool, error) {
	pvc, err := c.typed.CoreV1().PersistentVolumeClaims(namespace).Get(ctx, name, metav1.GetOptions{})
	if apierrors.IsNotFound(err) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	if err := validateManagedObject(pvc, instance, nil); err != nil {
		return false, fmt.Errorf("refuse cleanup PVC %s/%s: %w", namespace, name, err)
	}
	if preserveActiveMount {
		active, err := c.activePodMountingPVC(ctx, namespace, name)
		if err != nil {
			return false, err
		}
		if active {
			return true, nil
		}
	}
	uid := pvc.UID
	if err := c.typed.CoreV1().PersistentVolumeClaims(namespace).Delete(ctx, name, metav1.DeleteOptions{Preconditions: &metav1.Preconditions{UID: &uid}}); err != nil && !apierrors.IsNotFound(err) {
		return false, err
	}
	return false, nil
}

func (c *Client) activePodMountingPVC(ctx context.Context, namespace, claimName string) (bool, error) {
	pods, err := c.typed.CoreV1().Pods(namespace).List(ctx, metav1.ListOptions{})
	if err != nil {
		return false, fmt.Errorf("list Pods before managed NFS cleanup: %w", err)
	}
	for _, pod := range pods.Items {
		if pod.Status.Phase == corev1.PodSucceeded || pod.Status.Phase == corev1.PodFailed {
			continue
		}
		for _, volume := range pod.Spec.Volumes {
			if volume.PersistentVolumeClaim != nil && volume.PersistentVolumeClaim.ClaimName == claimName {
				return true, nil
			}
		}
	}
	return false, nil
}

func (c *Client) deleteStableLabeledSnapshot(ctx context.Context, namespace, name, instance string) error {
	snapshot, err := c.dynamic.Resource(volumeSnapshotGVR).Namespace(namespace).Get(ctx, name, metav1.GetOptions{})
	if apierrors.IsNotFound(err) {
		return nil
	}
	if err != nil {
		return err
	}
	if err := validateManagedObject(snapshot, instance, nil); err != nil {
		return fmt.Errorf("refuse cleanup VolumeSnapshot %s/%s: %w", namespace, name, err)
	}
	uid := snapshot.GetUID()
	if err := c.dynamic.Resource(volumeSnapshotGVR).Namespace(namespace).Delete(ctx, name, metav1.DeleteOptions{Preconditions: &metav1.Preconditions{UID: &uid}}); err != nil && !apierrors.IsNotFound(err) {
		return err
	}
	return nil
}

func (c *Client) deleteStableLabeledSecret(ctx context.Context, namespace, name, instance string) error {
	secret, err := c.typed.CoreV1().Secrets(namespace).Get(ctx, name, metav1.GetOptions{})
	if apierrors.IsNotFound(err) {
		return nil
	}
	if err != nil {
		return err
	}
	if err := validateManagedObject(secret, instance, nil); err != nil {
		return fmt.Errorf("refuse cleanup Secret %s/%s: %w", namespace, name, err)
	}
	uid := secret.UID
	if err := c.typed.CoreV1().Secrets(namespace).Delete(ctx, name, metav1.DeleteOptions{Preconditions: &metav1.Preconditions{UID: &uid}}); err != nil && !apierrors.IsNotFound(err) {
		return err
	}
	return nil
}

// PVs are cluster-scoped, but mount protection is local to this namespace.
// A prebound PV can outlive a failed PVC creation, so no claim UID is required.
func (c *Client) pvInCleanupScope(pv *corev1.PersistentVolume, namespace string) bool {
	if pv.Labels[run.LabelNamespace] != namespace || !validPVClaimRef(pv.Spec.ClaimRef) || pv.Spec.ClaimRef.Namespace != namespace {
		c.logger.Warn("preserving managed PV with missing or inconsistent namespace label or claimRef", "pv", pv.Name)
		return false
	}
	return true
}

func (c *Client) deleteStableLabeledPV(ctx context.Context, namespace, name, instance string) error {
	pv, err := c.typed.CoreV1().PersistentVolumes().Get(ctx, name, metav1.GetOptions{})
	if apierrors.IsNotFound(err) {
		return nil
	}
	if err != nil {
		return err
	}
	if err := validateManagedObject(pv, instance, nil); err != nil {
		return fmt.Errorf("refuse cleanup PV %s: %w", name, err)
	}
	if !c.pvInCleanupScope(pv, namespace) {
		return nil
	}
	uid := pv.UID
	if err := c.typed.CoreV1().PersistentVolumes().Delete(ctx, name, metav1.DeleteOptions{Preconditions: &metav1.Preconditions{UID: &uid}}); err != nil && !apierrors.IsNotFound(err) {
		return err
	}
	return nil
}
