package kube

import (
	"context"
	"errors"
	"fmt"
	"strconv"
	"time"

	"github.com/daleajackson/restic-k8s-backup/internal/run"
	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	apiequality "k8s.io/apimachinery/pkg/api/equality"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
)

// WaitForInspectionJob waits for the exact inspection Job reconstructed from
// spec. It accepts a zero-Pod interval only while that exact Job is still
// non-terminal and within its active deadline.
func (c *Client) WaitForInspectionJob(ctx context.Context, spec InspectionJobSpec, interval time.Duration) (ManagedInspection, *corev1.Pod, error) {
	var result ManagedInspection
	var pod *corev1.Pod
	err := waitForExactJob(ctx, interval, func() (jobWaitObservation, error) {
		observed, observedPod, deadline, err := c.observeInspectionForWait(ctx, spec)
		if err != nil {
			return jobWaitObservation{}, err
		}
		result, pod = observed, observedPod
		return jobWaitObservation{terminal: observed.Terminal, deadline: deadline}, nil
	})
	if err != nil {
		return ManagedInspection{}, nil, fmt.Errorf("wait for inspection Job %s/%s: %w", spec.Namespace, spec.Name, err)
	}
	return result, pod, nil
}

// ErrPinnedWorkerGone requires a known Job UID and conclusive absence of
// both the Job and its Pod. A missing result alone cannot establish this.
var ErrPinnedWorkerGone = errors.New("pinned worker Job and Pod are gone")

// WaitForManagedWorker waits for the exact worker Job reconstructed from
// spec. The WorkerSpec supplies the operation-specific immutable contract;
// labels alone never authorize waiting for or consuming a worker result.
func (c *Client) WaitForManagedWorker(ctx context.Context, spec WorkerSpec, interval time.Duration) (ManagedWorker, *corev1.Pod, error) {
	var result ManagedWorker
	var pod *corev1.Pod
	err := waitForExactJob(ctx, interval, func() (jobWaitObservation, error) {
		observed, observedPod, deadline, err := c.observeWorkerForWait(ctx, spec)
		if err != nil {
			return jobWaitObservation{}, err
		}
		result, pod = observed, observedPod
		return jobWaitObservation{terminal: observed.Terminal, deadline: deadline}, nil
	})
	if err != nil {
		return ManagedWorker{}, nil, fmt.Errorf("wait for managed worker Job %s/%s: %w", spec.Namespace, spec.Name, err)
	}
	return result, pod, nil
}

// ReattachedWorkerSpec is the independently reconstructible immutable
// contract for an already-running worker. It deliberately excludes observed
// environment values: the adapter validates the bounded operation-specific
// environment instead of deriving an expected spec from that Job.
type ReattachedWorkerSpec struct {
	Name                 string
	JobUID               types.UID
	Namespace            string
	Identity             ManagedIdentity
	Image                string
	ActiveDeadline       time.Duration
	CredentialSecretName string
	CredentialSecretKey  string
	NFSClaimName         string
	ClonePVCName         string
	VerificationPVCName  string
	// VerificationPVCOptional permits exactly two independently reconstructed
	// backup contracts: no verification claim, or this exact deterministic
	// verification claim.  A restart cannot recover the verification decision
	// from arbitrary observed Job fields, but the worker's immutable boolean
	// environment and mount shape must agree with the selected contract.
	VerificationPVCOptional bool
	TargetPVCName           string
	TargetPVCUID            types.UID
}

// WaitForReattachedManagedWorker waits for an already-created worker using a
// contract reconstructed from durable identity, configuration, and
// deterministic artifact names. It never treats arbitrary observed fields as
// its own expected specification.
func (c *Client) WaitForReattachedManagedWorker(ctx context.Context, spec ReattachedWorkerSpec, interval time.Duration) (ManagedWorker, *corev1.Pod, error) {
	var result ManagedWorker
	var pod *corev1.Pod
	err := waitForExactJob(ctx, interval, func() (jobWaitObservation, error) {
		observed, observedPod, deadline, err := c.observeReattachedWorkerForWait(ctx, spec)
		if err != nil {
			return jobWaitObservation{}, err
		}
		result, pod = observed, observedPod
		return jobWaitObservation{terminal: observed.Terminal, deadline: deadline}, nil
	})
	if err != nil {
		return ManagedWorker{}, nil, fmt.Errorf("wait for reattached managed worker Job %s/%s: %w", spec.Namespace, spec.Name, err)
	}
	return result, pod, nil
}

// jobWaitObservation is deliberately Job-specific rather than a generic
// resource framework: inspection and worker adapters retain their separate
// identity and immutable-contract validation.
type jobWaitObservation struct {
	terminal bool
	deadline time.Time
}

// waitForExactJob shares only bounded polling. Its adapters own all Job and
// Pod identity checks. The deadline timer prevents a long poll interval from
// extending a Job's configured active deadline.
func waitForExactJob(ctx context.Context, interval time.Duration, observe func() (jobWaitObservation, error)) error {
	if interval <= 0 {
		return fmt.Errorf("Job wait interval must be positive")
	}
	for {
		state, err := observe()
		if err != nil {
			return err
		}
		if state.terminal {
			return nil
		}
		remaining := time.Until(state.deadline)
		if remaining <= 0 {
			return fmt.Errorf("Job active deadline elapsed at %s", state.deadline.UTC().Format(time.RFC3339Nano))
		}
		wait := interval
		if remaining < wait {
			wait = remaining
		}
		timer := time.NewTimer(wait)
		select {
		case <-ctx.Done():
			if !timer.Stop() {
				<-timer.C
			}
			return ctx.Err()
		case <-timer.C:
		}
	}
}

func (c *Client) observeInspectionForWait(ctx context.Context, spec InspectionJobSpec) (ManagedInspection, *corev1.Pod, time.Time, error) {
	expected, err := BuildInspectionJob(spec)
	if err != nil {
		return ManagedInspection{}, nil, time.Time{}, err
	}
	job, err := c.typed.BatchV1().Jobs(spec.Namespace).Get(ctx, spec.Name, metav1.GetOptions{})
	if err != nil {
		return ManagedInspection{}, nil, time.Time{}, fmt.Errorf("get inspection Job %s/%s: %w", spec.Namespace, spec.Name, err)
	}
	if err := validateManagedObject(job, spec.Identity.Instance, &spec.Identity); err != nil {
		return ManagedInspection{}, nil, time.Time{}, fmt.Errorf("validate inspection Job %s/%s: %w", spec.Namespace, spec.Name, err)
	}
	if err := validateInspectionJobCompatibility(job, expected); err != nil {
		return ManagedInspection{}, nil, time.Time{}, fmt.Errorf("inspection Job %s/%s has incompatible immutable configuration: %w", spec.Namespace, spec.Name, err)
	}
	return c.observedInspectionJob(ctx, job, spec.Identity)
}

func (c *Client) observeWorkerForWait(ctx context.Context, spec WorkerSpec) (ManagedWorker, *corev1.Pod, time.Time, error) {
	expected, err := BuildWorkerJob(spec)
	if err != nil {
		return ManagedWorker{}, nil, time.Time{}, err
	}
	job, err := c.typed.BatchV1().Jobs(spec.Namespace).Get(ctx, spec.Name, metav1.GetOptions{})
	if spec.JobUID != "" && apierrors.IsNotFound(err) {
		expected.UID = spec.JobUID
		pod, checkErr := c.pinnedWorkerPod(ctx, expected, "")
		if checkErr != nil {
			return ManagedWorker{}, nil, time.Time{}, checkErr
		}
		if pod == nil {
			return ManagedWorker{}, nil, time.Time{}, ErrPinnedWorkerGone
		}
		return ManagedWorker{}, nil, time.Time{}, fmt.Errorf("missing pinned Job %s/%s still has Pod %s", spec.Namespace, spec.Name, pod.Name)
	}
	if err != nil {
		return ManagedWorker{}, nil, time.Time{}, fmt.Errorf("get managed worker Job %s/%s: %w", spec.Namespace, spec.Name, err)
	}
	if err := validateManagedObject(job, spec.Identity.Instance, &spec.Identity); err != nil {
		return ManagedWorker{}, nil, time.Time{}, fmt.Errorf("validate managed worker Job %s/%s: %w", spec.Namespace, spec.Name, err)
	}
	if spec.JobUID != "" && job.UID != spec.JobUID {
		return ManagedWorker{}, nil, time.Time{}, fmt.Errorf("managed worker Job %s/%s was replaced", spec.Namespace, spec.Name)
	}
	if err := validateWorkerJobCompatibility(job, expected); err != nil {
		return ManagedWorker{}, nil, time.Time{}, fmt.Errorf("managed worker Job %s/%s has incompatible immutable configuration: %w", spec.Namespace, spec.Name, err)
	}
	return c.observedWorkerJob(ctx, job, spec.Identity)
}

func (c *Client) observeReattachedWorkerForWait(ctx context.Context, spec ReattachedWorkerSpec) (ManagedWorker, *corev1.Pod, time.Time, error) {
	verificationName := spec.VerificationPVCName
	if spec.VerificationPVCOptional {
		verificationName = ""
	}
	expected, err := BuildWorkerJob(WorkerSpec{
		Name: spec.Name, Namespace: spec.Namespace, Identity: spec.Identity, Image: spec.Image,
		Args:           []string{string(spec.Identity.Operation)},
		ActiveDeadline: spec.ActiveDeadline, CredentialSecretName: spec.CredentialSecretName,
		CredentialSecretKey: spec.CredentialSecretKey, NFSClaimName: spec.NFSClaimName,
		ClonePVCName: spec.ClonePVCName, VerificationPVCName: verificationName,
		TargetPVCName: spec.TargetPVCName, TargetPVCUID: spec.TargetPVCUID,
	})
	if err != nil {
		return ManagedWorker{}, nil, time.Time{}, err
	}
	job, err := c.typed.BatchV1().Jobs(spec.Namespace).Get(ctx, spec.Name, metav1.GetOptions{})
	if err != nil {
		return ManagedWorker{}, nil, time.Time{}, fmt.Errorf("get reattached managed worker Job %s/%s: %w", spec.Namespace, spec.Name, err)
	}
	if err := validateManagedObject(job, spec.Identity.Instance, &spec.Identity); err != nil {
		return ManagedWorker{}, nil, time.Time{}, fmt.Errorf("validate reattached managed worker Job %s/%s: %w", spec.Namespace, spec.Name, err)
	}
	if spec.JobUID != "" && job.UID != spec.JobUID {
		return ManagedWorker{}, nil, time.Time{}, fmt.Errorf("reattached managed worker Job %s/%s was replaced", spec.Namespace, spec.Name)
	}
	var verificationExpected *batchv1.Job
	if spec.VerificationPVCName != "" {
		verificationExpected, err = BuildWorkerJob(WorkerSpec{
			Name: spec.Name, Namespace: spec.Namespace, Identity: spec.Identity, Image: spec.Image,
			Args: []string{string(spec.Identity.Operation)}, ActiveDeadline: spec.ActiveDeadline,
			CredentialSecretName: spec.CredentialSecretName, CredentialSecretKey: spec.CredentialSecretKey,
			NFSClaimName: spec.NFSClaimName, ClonePVCName: spec.ClonePVCName,
			VerificationPVCName: spec.VerificationPVCName, TargetPVCName: spec.TargetPVCName,
		})
		if err != nil {
			return ManagedWorker{}, nil, time.Time{}, err
		}
	}
	if err := validateReattachedWorkerJobCompatibility(job, expected, verificationExpected, spec.VerificationPVCOptional, spec.Identity); err != nil {
		return ManagedWorker{}, nil, time.Time{}, fmt.Errorf("reattached managed worker Job %s/%s has incompatible immutable configuration: %w", spec.Namespace, spec.Name, err)
	}
	return c.observedWorkerJob(ctx, job, spec.Identity)
}

func (c *Client) observedInspectionJob(ctx context.Context, job *batchv1.Job, identity ManagedIdentity) (ManagedInspection, *corev1.Pod, time.Time, error) {
	pod, terminal, succeeded, deadline, err := c.observedJobPod(ctx, job, identity)
	if err != nil {
		return ManagedInspection{}, nil, time.Time{}, err
	}
	return ManagedInspection{Job: job.DeepCopy(), Identity: identity, Terminal: terminal, Succeeded: succeeded}, pod, deadline, nil
}

func (c *Client) observedWorkerJob(ctx context.Context, job *batchv1.Job, identity ManagedIdentity) (ManagedWorker, *corev1.Pod, time.Time, error) {
	pod, terminal, succeeded, deadline, err := c.observedJobPod(ctx, job, identity)
	if err != nil {
		return ManagedWorker{}, nil, time.Time{}, err
	}
	worker := ManagedWorker{Job: job.DeepCopy(), Identity: identity, Terminal: terminal, Succeeded: succeeded}
	if pod != nil {
		worker.PodUID = pod.UID
	}
	return worker, pod, deadline, nil
}

func (c *Client) observedJobPod(ctx context.Context, job *batchv1.Job, identity ManagedIdentity) (*corev1.Pod, bool, bool, time.Time, error) {
	terminal, succeeded := managedJobCompletion(job.Status)
	pod, err := c.exactWorkerPodOrNone(ctx, job)
	if err != nil {
		return nil, false, false, time.Time{}, err
	}
	if pod == nil {
		if terminal {
			return nil, false, false, time.Time{}, fmt.Errorf("terminal Job %s/%s has no controlled Pod", job.Namespace, job.Name)
		}
		deadline, err := managedJobDeadline(job)
		if err != nil {
			return nil, false, false, time.Time{}, err
		}
		return nil, false, false, deadline, nil
	}
	if err := validateManagedObject(pod, identity.Instance, &identity); err != nil {
		return nil, false, false, time.Time{}, fmt.Errorf("validate controlled Pod %s/%s: %w", pod.Namespace, pod.Name, err)
	}
	if terminal && !isTerminalPod(pod) {
		return nil, false, false, time.Time{}, fmt.Errorf("terminal Job %s/%s has non-terminal controlled Pod %s/%s", job.Namespace, job.Name, pod.Namespace, pod.Name)
	}
	if terminal && !succeeded && awaitingFailureCondition(job, pod) {
		terminal = false
	}
	if terminal {
		return pod, true, succeeded, time.Time{}, nil
	}
	deadline, err := managedJobDeadline(job)
	if err != nil {
		return nil, false, false, time.Time{}, err
	}
	return pod, terminal, succeeded, deadline, nil
}

// Kubernetes can increment the failed counter before setting JobFailed.
// A retry-eligible result must wait for that final controller decision.
func awaitingFailureCondition(job *batchv1.Job, pod *corev1.Pod) bool {
	for _, condition := range job.Status.Conditions {
		if condition.Type == batchv1.JobFailed && condition.Status == corev1.ConditionTrue {
			return false
		}
	}
	status, err := terminatedWorkerStatus(pod)
	if err != nil {
		return false
	}
	result, err := run.Decode([]byte(status.State.Terminated.Message))
	return err == nil && result.ErrorCode == run.RestoreTargetENOSPC
}

func managedJobDeadline(job *batchv1.Job) (time.Time, error) {
	if job.Spec.ActiveDeadlineSeconds == nil || *job.Spec.ActiveDeadlineSeconds <= 0 {
		return time.Time{}, fmt.Errorf("Job %s/%s has no positive active deadline", job.Namespace, job.Name)
	}
	start := job.Status.StartTime
	if start == nil || start.IsZero() {
		start = &job.CreationTimestamp
	}
	if start.IsZero() {
		return time.Time{}, fmt.Errorf("Job %s/%s has no start or creation time for its active deadline", job.Namespace, job.Name)
	}
	return start.Add(time.Duration(*job.Spec.ActiveDeadlineSeconds) * time.Second), nil
}

// exactWorkerPodOrNone retains exact ownership checks while exposing the one
// safe zero-Pod state needed by the bounded waiters. Existing direct
// observation remains strict through exactWorkerPod.
func (c *Client) exactWorkerPodOrNone(ctx context.Context, job *batchv1.Job) (*corev1.Pod, error) {
	if job.UID == "" {
		return nil, fmt.Errorf("worker Job %s/%s has no UID", job.Namespace, job.Name)
	}
	return c.findWorkerPod(ctx, job, "", metav1.ListOptions{LabelSelector: "job-name=" + job.Name})
}

func (c *Client) pinnedWorkerPod(ctx context.Context, job *batchv1.Job, podUID types.UID) (*corev1.Pod, error) {
	// A missing or changed label must not hide a still-present Pod. When
	// the Job UID was never saved, any related Pod is ambiguous evidence.
	return c.findWorkerPod(ctx, job, podUID, metav1.ListOptions{})
}

func (c *Client) findWorkerPod(ctx context.Context, job *batchv1.Job, podUID types.UID, opts metav1.ListOptions) (*corev1.Pod, error) {
	pods, err := c.typed.CoreV1().Pods(job.Namespace).List(ctx, opts)
	if err != nil {
		return nil, fmt.Errorf("list Pods for worker Job %s/%s: %w", job.Namespace, job.Name, err)
	}
	matched := make([]*corev1.Pod, 0, 1)
	for index := range pods.Items {
		pod := &pods.Items[index]
		controller := metav1.GetControllerOf(pod)
		sameRun := job.Labels[run.LabelRunID] != "" && pod.Labels[run.LabelRunID] == job.Labels[run.LabelRunID] &&
			pod.Labels[run.LabelInstance] == job.Labels[run.LabelInstance] && pod.Labels[run.LabelSourcePVC] == job.Labels[run.LabelSourcePVC]
		relatedOwner := controller != nil && (controller.Kind == "Job" && controller.Name == job.Name || job.UID != "" && controller.UID == job.UID)
		if !sameRun && !relatedOwner && pod.Labels["job-name"] != job.Name && pod.Labels[batchv1.JobNameLabel] != job.Name &&
			(podUID == "" || pod.UID != podUID) {
			continue
		}
		if job.UID == "" || controller == nil || controller.Kind != "Job" || controller.Name != job.Name || controller.UID != job.UID {
			return nil, fmt.Errorf("Pod %s/%s selected for worker Job %s has an uncertain controller", pod.Namespace, pod.Name, job.Name)
		}
		matched = append(matched, pod)
	}
	if len(matched) > 1 {
		return nil, fmt.Errorf("worker Job %s/%s UID %q has %d controlled Pods; exactly one is required for observation", job.Namespace, job.Name, job.UID, len(matched))
	}
	if len(matched) == 0 {
		return nil, nil
	}
	return matched[0].DeepCopy(), nil
}

// validateWorkerJobCompatibility reconstructs the expected Job from the
// operation-specific WorkerSpec, then permits only Kubernetes-generated
// metadata and known server defaults to differ.
func validateWorkerJobCompatibility(actual, expected *batchv1.Job) error {
	if actual == nil || expected == nil {
		return fmt.Errorf("worker Job is required")
	}
	if actual.DeletionTimestamp != nil {
		return fmt.Errorf("worker Job is terminating")
	}
	return validateWorkerJobSpec(actual, expected)
}

func validateWorkerJobSpec(actual, expected *batchv1.Job) error {
	actualCopy := actual.DeepCopy()
	expectedCopy := expected.DeepCopy()
	if err := normalizeGeneratedJobMetadata(actualCopy); err != nil {
		return err
	}
	normalizeWorkerJobDefaults(&actualCopy.Spec)
	normalizeWorkerJobDefaults(&expectedCopy.Spec)
	if !apiequality.Semantic.DeepEqual(actualCopy.Spec, expectedCopy.Spec) {
		return fmt.Errorf("worker Job immutable contract differs")
	}
	return nil
}

func validateReattachedWorkerJobCompatibility(actual, expected, verificationExpected *batchv1.Job, verificationOptional bool, identity ManagedIdentity) error {
	if actual == nil || expected == nil {
		return fmt.Errorf("worker Job is required")
	}
	if actual.DeletionTimestamp != nil {
		return fmt.Errorf("worker Job is terminating")
	}
	candidates := []*batchv1.Job{expected}
	if verificationOptional && verificationExpected != nil {
		candidates = append(candidates, verificationExpected)
	}
	for index, candidate := range candidates {
		actualCopy := actual.DeepCopy()
		expectedCopy := candidate.DeepCopy()
		if err := normalizeGeneratedJobMetadata(actualCopy); err != nil {
			return err
		}
		normalizeWorkerJobDefaults(&actualCopy.Spec)
		normalizeWorkerJobDefaults(&expectedCopy.Spec)
		actualContainer, expectedContainer, err := workerContainers(actualCopy, expectedCopy)
		if err != nil {
			return err
		}
		actualEnv := actualContainer.Env
		actualContainer.Env = expectedContainer.Env
		verification := verificationExpected != nil && (!verificationOptional || index == 1)
		// The orchestrator validates the frozen inputs against the installation
		// and live pins. Only the original verification worker can carry them.
		if value, ok := actualCopy.Spec.Template.Annotations[VerificationContextAnnotation]; ok &&
			verification && identity.Operation == run.OperationBackup && validVerificationContext(value) {
			expectedCopy.Spec.Template.Annotations = map[string]string{VerificationContextAnnotation: value}
		}
		if !apiequality.Semantic.DeepEqual(actualCopy.Spec, expectedCopy.Spec) {
			continue
		}
		return validateReattachedWorkerEnvironment(actualEnv, expectedContainer.Env, actual.Namespace, identity, &verification)
	}
	return fmt.Errorf("worker Job immutable contract differs")
}

func workerContainers(actual, expected *batchv1.Job) (*corev1.Container, *corev1.Container, error) {
	if len(actual.Spec.Template.Spec.Containers) != 1 || len(expected.Spec.Template.Spec.Containers) != 1 {
		return nil, nil, fmt.Errorf("worker Job must have exactly one worker container")
	}
	return &actual.Spec.Template.Spec.Containers[0], &expected.Spec.Template.Spec.Containers[0], nil
}

func validateReattachedWorkerEnvironment(actual, expected []corev1.EnvVar, namespace string, identity ManagedIdentity, verificationExpected *bool) error {
	values := make(map[string]corev1.EnvVar, len(actual))
	for _, value := range actual {
		if _, duplicate := values[value.Name]; duplicate {
			return fmt.Errorf("worker environment has duplicate %q", value.Name)
		}
		values[value.Name] = value
	}
	password, ok := values["RESTIC_PASSWORD"]
	if !ok || len(expected) != 1 || !apiequality.Semantic.DeepEqual(password, expected[0]) {
		return fmt.Errorf("worker environment does not have the expected credential reference")
	}
	requireValue := func(name, want string) error {
		value, found := values[name]
		if !found || value.ValueFrom != nil || value.Value != want {
			return fmt.Errorf("worker environment %s does not match its immutable identity", name)
		}
		return nil
	}
	if err := requireValue("RESTIC_WORKER_REPOSITORY", identity.Instance+"/"+namespace+"/"+identity.SourcePVC); err != nil {
		return err
	}
	if err := requireValue("RESTIC_WORKER_RUN_ID", string(identity.RunID)); err != nil {
		return err
	}
	switch identity.Operation {
	case run.OperationBackup:
		if len(values) != 8 {
			return fmt.Errorf("backup worker environment has unexpected variables")
		}
		for _, name := range []string{"RESTIC_WORKER_INITIALIZE", "RESTIC_WORKER_VERIFY", "RESTIC_WORKER_PRUNE"} {
			value, found := values[name]
			if !found || value.ValueFrom != nil || (value.Value != "true" && value.Value != "false") {
				return fmt.Errorf("backup worker environment %s must be a boolean", name)
			}
		}
		if verificationExpected != nil && values["RESTIC_WORKER_VERIFY"].Value != strconv.FormatBool(*verificationExpected) {
			return fmt.Errorf("backup worker verification environment does not match its immutable mount contract")
		}
		for _, name := range []string{"RESTIC_WORKER_KEEP_DAILY", "RESTIC_WORKER_KEEP_WEEKLY"} {
			value, found := values[name]
			if !found || value.ValueFrom != nil {
				return fmt.Errorf("backup worker environment %s is required", name)
			}
			parsed, err := strconv.ParseInt(value.Value, 10, 64)
			if err != nil || parsed < 0 {
				return fmt.Errorf("backup worker environment %s must be non-negative", name)
			}
		}
	case run.OperationRestore:
		if len(values) != 5 {
			return fmt.Errorf("restore worker environment has unexpected variables")
		}
		snapshot, found := values["RESTIC_WORKER_SNAPSHOT"]
		if !found || snapshot.ValueFrom != nil || run.ValidateSnapshotID(snapshot.Value) != nil {
			return fmt.Errorf("restore worker environment has no valid exact snapshot ID")
		}
		allow, found := values["RESTIC_WORKER_ALLOW_NON_EMPTY"]
		if !found || allow.ValueFrom != nil || (allow.Value != "true" && allow.Value != "false") {
			return fmt.Errorf("restore worker environment RESTIC_WORKER_ALLOW_NON_EMPTY must be a boolean")
		}
	default:
		return fmt.Errorf("unsupported worker operation %q", identity.Operation)
	}
	return nil
}

func normalizeWorkerJobDefaults(spec *batchv1.JobSpec) {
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
