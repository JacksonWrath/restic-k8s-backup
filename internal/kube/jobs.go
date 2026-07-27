package kube

import (
	"context"
	"fmt"
	"io"
	"strings"
	"time"

	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	apiequality "k8s.io/apimachinery/pkg/api/equality"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
)

type JobStatus struct {
	Complete  bool
	Succeeded bool
	Pod       *corev1.Pod
}

type JobObservationState string

const (
	JobObservationTerminalSucceeded JobObservationState = "terminal-succeeded"
	JobObservationTerminalFailed    JobObservationState = "terminal-failed"
	JobObservationStillActive       JobObservationState = "still-active"
	JobObservationFailed            JobObservationState = "observation-failed"
)

type JobObservation struct {
	State          JobObservationState
	PendingPodName string
	PendingFor     time.Duration
}

type ContainerTermination struct {
	ExitCode int32
	Message  string
	Found    bool
}

type JobFailure struct {
	JobReason            string
	Message              string
	PodName              string
	PodPhase             corev1.PodPhase
	ContainerName        string
	ContainerReason      string
	ContainerMessage     string
	ContainerTerminated  bool
	PodConditionMessages []string
}

func (failure JobFailure) String() string {
	parts := make([]string, 0, 8)
	if failure.JobReason != "" {
		parts = append(parts, "job reason="+failure.JobReason)
	}
	if failure.Message != "" {
		parts = append(parts, "message="+failure.Message)
	}
	if failure.PodName != "" {
		parts = append(parts, "pod="+failure.PodName)
	}
	if failure.PodPhase != "" {
		parts = append(parts, "phase="+string(failure.PodPhase))
	}
	if failure.ContainerName != "" {
		parts = append(parts, "container="+failure.ContainerName)
	}
	if failure.ContainerTerminated {
		if failure.ContainerReason != "" {
			parts = append(parts, "reason="+failure.ContainerReason)
		}
		if failure.ContainerMessage != "" {
			parts = append(parts, "message="+failure.ContainerMessage)
		}
	} else {
		if failure.ContainerReason != "" {
			parts = append(parts, "containerReason="+failure.ContainerReason)
		}
		if failure.ContainerMessage != "" {
			parts = append(parts, "containerMessage="+failure.ContainerMessage)
		}
	}
	for _, message := range failure.PodConditionMessages {
		parts = append(parts, "podConditionMessage="+message)
	}
	if len(parts) == 2 && failure.PodName != "" && failure.PodPhase == corev1.PodPending {
		parts = append(parts, "reason=timed out waiting in Pending phase (>5 minutes)")
	}
	if len(parts) == 0 {
		return "job did not succeed; inspect job logs for details"
	}
	return strings.Join(parts, ", ")
}

func (c *Client) CreateOrValidateJob(ctx context.Context, job *batchv1.Job) error {
	jobs := c.typed.BatchV1().Jobs(job.Namespace)
	if _, err := jobs.Create(ctx, job, metav1.CreateOptions{}); err == nil {
		return nil
	} else if !apierrors.IsAlreadyExists(err) {
		return fmt.Errorf("create Job %s/%s: %w", job.Namespace, job.Name, err)
	}
	existing, err := jobs.Get(ctx, job.Name, metav1.GetOptions{})
	if err != nil {
		return fmt.Errorf("get existing Job %s/%s: %w", job.Namespace, job.Name, err)
	}
	if err := validateExpectedMetadata(existing, job); err != nil {
		return fmt.Errorf("validate existing Job %s/%s: %w", job.Namespace, job.Name, err)
	}
	if !apiequality.Semantic.DeepDerivative(job.Spec, existing.Spec) {
		return fmt.Errorf("existing Job %s/%s has incompatible spec", job.Namespace, job.Name)
	}
	return nil
}

func (c *Client) ListJobs(ctx context.Context, namespace, selector string) (*batchv1.JobList, error) {
	return c.typed.BatchV1().Jobs(namespace).List(ctx, metav1.ListOptions{LabelSelector: selector})
}

func (c *Client) InspectJob(ctx context.Context, namespace, name string) (JobStatus, error) {
	job, err := c.typed.BatchV1().Jobs(namespace).Get(ctx, name, metav1.GetOptions{})
	if err != nil {
		return JobStatus{}, err
	}
	return c.inspectJob(ctx, job)
}

func (c *Client) inspectJob(ctx context.Context, job *batchv1.Job) (JobStatus, error) {
	complete, succeeded := JobCompletion(job.Status)
	if complete {
		return JobStatus{Complete: true, Succeeded: succeeded}, nil
	}
	pod, err := c.jobPod(ctx, job)
	if err != nil {
		return JobStatus{}, err
	}
	return JobStatus{Pod: pod}, nil
}

func (c *Client) WaitForJobCompletion(ctx context.Context, namespace, name string, interval, pendingTimeout time.Duration, now func() time.Time) (JobObservation, error) {
	if now == nil {
		now = time.Now
	}
	job, err := c.typed.BatchV1().Jobs(namespace).Get(ctx, name, metav1.GetOptions{})
	if err != nil {
		return JobObservation{State: JobObservationFailed}, fmt.Errorf("get Job %s/%s before observation: %w", namespace, name, err)
	}
	if job.UID == "" {
		return JobObservation{State: JobObservationFailed}, fmt.Errorf("Job %s/%s has no UID", namespace, name)
	}
	expectedUID := job.UID
	result := JobObservation{State: JobObservationFailed}
	var pendingStart time.Time
	err = poll(ctx, interval, func() (bool, error) {
		current, err := c.typed.BatchV1().Jobs(namespace).Get(ctx, name, metav1.GetOptions{})
		if err != nil {
			return false, fmt.Errorf("get Job %s/%s during observation: %w", namespace, name, err)
		}
		if current.UID != expectedUID {
			return false, fmt.Errorf("Job %s/%s UID changed from %q to %q during observation", namespace, name, expectedUID, current.UID)
		}
		status, err := c.inspectJob(ctx, current)
		if err != nil {
			return false, err
		}
		if status.Complete {
			if status.Succeeded {
				result.State = JobObservationTerminalSucceeded
			} else {
				result.State = JobObservationTerminalFailed
			}
			return true, nil
		}
		if status.Pod == nil || status.Pod.Status.Phase != corev1.PodPending {
			pendingStart = time.Time{}
			return false, nil
		}
		if pendingStart.IsZero() {
			if !status.Pod.CreationTimestamp.IsZero() {
				pendingStart = status.Pod.CreationTimestamp.Time
			} else {
				pendingStart = now()
			}
		}
		pendingFor := now().Sub(pendingStart)
		if pendingFor > pendingTimeout {
			result.State = JobObservationStillActive
			result.PendingPodName = status.Pod.Name
			result.PendingFor = pendingFor
			return true, nil
		}
		return false, nil
	})
	if err != nil {
		result.State = JobObservationFailed
	}
	return result, err
}

func JobCompletion(status batchv1.JobStatus) (bool, bool) {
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

// JobPod returns the sole Pod controlled by the exact current Job UID. A label
// narrows discovery but never proves ownership, and ambiguity is an error.
func (c *Client) JobPod(ctx context.Context, namespace, jobName string) (*corev1.Pod, error) {
	job, err := c.typed.BatchV1().Jobs(namespace).Get(ctx, jobName, metav1.GetOptions{})
	if err != nil {
		return nil, fmt.Errorf("get Job %s/%s before Pod discovery: %w", namespace, jobName, err)
	}
	return c.jobPod(ctx, job)
}

func (c *Client) jobPod(ctx context.Context, job *batchv1.Job) (*corev1.Pod, error) {
	if job.UID == "" {
		return nil, fmt.Errorf("Job %s/%s has no UID", job.Namespace, job.Name)
	}
	pods, err := c.typed.CoreV1().Pods(job.Namespace).List(ctx, metav1.ListOptions{LabelSelector: "job-name=" + job.Name})
	if err != nil {
		return nil, fmt.Errorf("list pods for Job %s/%s: %w", job.Namespace, job.Name, err)
	}
	var selected *corev1.Pod
	for i := range pods.Items {
		pod := &pods.Items[i]
		controller := metav1.GetControllerOf(pod)
		if controller == nil {
			return nil, fmt.Errorf("Pod %s/%s labeled for Job %s has no controlling owner reference", pod.Namespace, pod.Name, job.Name)
		}
		if controller.UID != job.UID || controller.Name != job.Name || controller.Kind != "Job" {
			return nil, fmt.Errorf("Pod %s/%s labeled for Job %s is controlled by %s %q UID %q, expected Job %q UID %q", pod.Namespace, pod.Name, job.Name, controller.Kind, controller.Name, controller.UID, job.Name, job.UID)
		}
		if pod.UID == "" {
			return nil, fmt.Errorf("Pod %s/%s controlled by Job %s has no UID", pod.Namespace, pod.Name, job.Name)
		}
		if selected != nil {
			return nil, fmt.Errorf("Job %s/%s UID %q has multiple controlled Pods %q and %q", job.Namespace, job.Name, job.UID, selected.Name, pod.Name)
		}
		selected = pod.DeepCopy()
	}
	return selected, nil
}

func (c *Client) jobPodByUID(ctx context.Context, namespace, jobName string, jobUID types.UID) (*corev1.Pod, error) {
	return c.jobPod(ctx, &batchv1.Job{ObjectMeta: metav1.ObjectMeta{Name: jobName, Namespace: namespace, UID: jobUID}})
}

func (c *Client) WaitForJobPod(ctx context.Context, namespace, jobName string, interval time.Duration) (*corev1.Pod, error) {
	job, err := c.typed.BatchV1().Jobs(namespace).Get(ctx, jobName, metav1.GetOptions{})
	if err != nil {
		return nil, fmt.Errorf("get Job %s/%s before waiting for Pod: %w", namespace, jobName, err)
	}
	if job.UID == "" {
		return nil, fmt.Errorf("Job %s/%s has no UID", namespace, jobName)
	}
	jobUID := job.UID
	var selected *corev1.Pod
	err = poll(ctx, interval, func() (bool, error) {
		pod, err := c.jobPodByUID(ctx, namespace, jobName, jobUID)
		if err != nil {
			return false, err
		}
		selected = pod
		return pod != nil, nil
	})
	return selected, err
}

func (c *Client) OpenJobLogs(ctx context.Context, namespace, jobName string, follow bool) (io.ReadCloser, string, error) {
	pod, err := c.WaitForJobPod(ctx, namespace, jobName, 3*time.Second)
	if err != nil {
		return nil, "", err
	}
	req := c.typed.CoreV1().Pods(namespace).GetLogs(pod.Name, &corev1.PodLogOptions{Follow: follow})
	stream, err := req.Stream(ctx)
	if err != nil {
		return nil, pod.Name, fmt.Errorf("open logs for pod %s/%s: %w", namespace, pod.Name, err)
	}
	return stream, pod.Name, nil
}

func (c *Client) InspectJobFailure(ctx context.Context, namespace, jobName string) (JobFailure, error) {
	job, err := c.typed.BatchV1().Jobs(namespace).Get(ctx, jobName, metav1.GetOptions{})
	if err != nil {
		return JobFailure{}, fmt.Errorf("get Job %s/%s before failure inspection: %w", namespace, jobName, err)
	}
	for _, condition := range job.Status.Conditions {
		if condition.Type == batchv1.JobFailed && condition.Status == corev1.ConditionTrue {
			if condition.Reason != "" || condition.Message != "" {
				return JobFailure{JobReason: condition.Reason, Message: condition.Message}, nil
			}
		}
	}

	pod, err := c.jobPod(ctx, job)
	if err != nil {
		return JobFailure{}, err
	}
	if pod == nil {
		return JobFailure{}, nil
	}
	failure := JobFailure{PodName: pod.Name, PodPhase: pod.Status.Phase}
	if pod.Status.Phase == corev1.PodPending {
		for _, status := range pod.Status.ContainerStatuses {
			if status.State.Waiting != nil {
				failure.ContainerReason = status.State.Waiting.Reason
				failure.ContainerMessage = status.State.Waiting.Message
				break
			}
		}
		for _, condition := range pod.Status.Conditions {
			if condition.Status == corev1.ConditionFalse && condition.Message != "" {
				failure.PodConditionMessages = append(failure.PodConditionMessages, condition.Message)
			}
		}
		return failure, nil
	}
	for _, status := range pod.Status.ContainerStatuses {
		if status.State.Terminated != nil {
			failure.ContainerName = status.Name
			failure.ContainerReason = status.State.Terminated.Reason
			failure.ContainerMessage = status.State.Terminated.Message
			failure.ContainerTerminated = true
			return failure, nil
		}
	}
	return failure, nil
}

func (c *Client) JobContainerExitCode(ctx context.Context, namespace, jobName, containerName string) (int32, bool, error) {
	termination, err := c.JobContainerTermination(ctx, namespace, jobName, containerName)
	return termination.ExitCode, termination.Found, err
}

func (c *Client) JobContainerTermination(ctx context.Context, namespace, jobName, containerName string) (ContainerTermination, error) {
	pod, err := c.JobPod(ctx, namespace, jobName)
	if err != nil {
		return ContainerTermination{}, err
	}
	if pod == nil {
		return ContainerTermination{}, nil
	}
	for _, status := range pod.Status.ContainerStatuses {
		if status.Name == containerName && status.State.Terminated != nil {
			return ContainerTermination{
				ExitCode: status.State.Terminated.ExitCode,
				Message:  status.State.Terminated.Message,
				Found:    true,
			}, nil
		}
	}
	return ContainerTermination{}, nil
}

func (c *Client) DeleteJobAndPods(ctx context.Context, namespace, jobName string, ownership Ownership) error {
	job, pod, err := c.preflightJobDeletion(ctx, namespace, jobName, ownership)
	if err != nil || job == nil {
		return err
	}
	if pod != nil {
		podUID := pod.UID
		if err := c.typed.CoreV1().Pods(namespace).Delete(ctx, pod.Name, metav1.DeleteOptions{Preconditions: &metav1.Preconditions{UID: &podUID}}); err != nil && !apierrors.IsNotFound(err) {
			return fmt.Errorf("delete pod %s/%s for Job %s: %w", namespace, pod.Name, jobName, err)
		}
		if err := poll(ctx, 2*time.Second, func() (bool, error) {
			remaining, err := c.jobPodByUID(ctx, namespace, jobName, job.UID)
			if err != nil {
				return false, err
			}
			return remaining == nil, nil
		}); err != nil {
			return fmt.Errorf("wait for pod %s/%s controlled by Job %s UID %q to disappear: %w", namespace, pod.Name, jobName, job.UID, err)
		}
	}
	background := metav1.DeletePropagationBackground
	jobUID := job.UID
	if err := c.typed.BatchV1().Jobs(namespace).Delete(ctx, jobName, metav1.DeleteOptions{PropagationPolicy: &background, Preconditions: &metav1.Preconditions{UID: &jobUID}}); err != nil && !apierrors.IsNotFound(err) {
		return fmt.Errorf("delete Job %s/%s: %w", namespace, jobName, err)
	}
	return nil
}

// PreflightJobDeletion resolves the exact Job UID and validates the complete
// candidate Pod set without mutating either resource.
func (c *Client) PreflightJobDeletion(ctx context.Context, namespace, jobName string, ownership Ownership) error {
	_, _, err := c.preflightJobDeletion(ctx, namespace, jobName, ownership)
	return err
}

func (c *Client) preflightJobDeletion(ctx context.Context, namespace, jobName string, ownership Ownership) (*batchv1.Job, *corev1.Pod, error) {
	jobs := c.typed.BatchV1().Jobs(namespace)
	job, err := jobs.Get(ctx, jobName, metav1.GetOptions{})
	if apierrors.IsNotFound(err) {
		return nil, nil, nil
	}
	if err != nil {
		return nil, nil, fmt.Errorf("get Job %s/%s before deletion: %w", namespace, jobName, err)
	}
	if err := validateOwnership(job, ownership); err != nil {
		return nil, nil, fmt.Errorf("refuse to delete Job %s/%s: %w", namespace, jobName, err)
	}
	pod, err := c.jobPod(ctx, job)
	if err != nil {
		return nil, nil, fmt.Errorf("preflight Pods before deleting Job %s/%s: %w", namespace, jobName, err)
	}
	return job.DeepCopy(), pod, nil
}

func (c *Client) DeleteJob(ctx context.Context, namespace, name string, ownership Ownership) error {
	jobs := c.typed.BatchV1().Jobs(namespace)
	job, err := jobs.Get(ctx, name, metav1.GetOptions{})
	if apierrors.IsNotFound(err) {
		return nil
	}
	if err != nil {
		return fmt.Errorf("get Job %s/%s before deletion: %w", namespace, name, err)
	}
	if err := validateOwnership(job, ownership); err != nil {
		return fmt.Errorf("refuse to delete Job %s/%s: %w", namespace, name, err)
	}
	if _, err := c.jobPod(ctx, job); err != nil {
		return fmt.Errorf("preflight Pods before deleting Job %s/%s: %w", namespace, name, err)
	}
	background := metav1.DeletePropagationBackground
	jobUID := job.UID
	if err := jobs.Delete(ctx, name, metav1.DeleteOptions{PropagationPolicy: &background, Preconditions: &metav1.Preconditions{UID: &jobUID}}); err != nil && !apierrors.IsNotFound(err) {
		return fmt.Errorf("delete Job %s/%s: %w", namespace, name, err)
	}
	return nil
}
