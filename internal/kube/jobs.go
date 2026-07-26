package kube

import (
	"context"
	"fmt"
	"io"
	"sort"
	"strings"
	"time"

	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	apiequality "k8s.io/apimachinery/pkg/api/equality"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

type JobStatus struct {
	Complete  bool
	Succeeded bool
	Pod       *corev1.Pod
}

type JobResult struct {
	Succeeded      bool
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
	complete, succeeded := JobCompletion(job.Status)
	if complete {
		return JobStatus{Complete: true, Succeeded: succeeded}, nil
	}
	pod, err := c.JobPod(ctx, namespace, name)
	if err != nil {
		return JobStatus{}, err
	}
	return JobStatus{Pod: pod}, nil
}

func (c *Client) WaitForJobCompletion(ctx context.Context, namespace, name string, interval, pendingTimeout time.Duration, now func() time.Time) (JobResult, error) {
	if now == nil {
		now = time.Now
	}
	var result JobResult
	var pendingStart time.Time
	err := poll(ctx, interval, func() (bool, error) {
		status, err := c.InspectJob(ctx, namespace, name)
		if err != nil {
			return false, err
		}
		if status.Complete {
			result.Succeeded = status.Succeeded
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
			result.PendingPodName = status.Pod.Name
			result.PendingFor = pendingFor
			return true, nil
		}
		return false, nil
	})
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

// JobPod consistently selects the newest non-deleting pod. This handles Job
// retries while keeping logs, exit codes, and failure details on one attempt.
func (c *Client) JobPod(ctx context.Context, namespace, jobName string) (*corev1.Pod, error) {
	pods, err := c.typed.CoreV1().Pods(namespace).List(ctx, metav1.ListOptions{LabelSelector: "job-name=" + jobName})
	if err != nil {
		return nil, fmt.Errorf("list pods for Job %s/%s: %w", namespace, jobName, err)
	}
	active := pods.Items[:0]
	for _, pod := range pods.Items {
		if pod.DeletionTimestamp == nil {
			active = append(active, pod)
		}
	}
	if len(active) == 0 {
		return nil, nil
	}
	sort.Slice(active, func(i, j int) bool {
		if active[i].CreationTimestamp.Equal(&active[j].CreationTimestamp) {
			return active[i].Name > active[j].Name
		}
		return active[i].CreationTimestamp.After(active[j].CreationTimestamp.Time)
	})
	return active[0].DeepCopy(), nil
}

func (c *Client) WaitForJobPod(ctx context.Context, namespace, jobName string, interval time.Duration) (*corev1.Pod, error) {
	var selected *corev1.Pod
	err := poll(ctx, interval, func() (bool, error) {
		pod, err := c.JobPod(ctx, namespace, jobName)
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

func (c *Client) InspectJobFailure(ctx context.Context, namespace, jobName string) JobFailure {
	job, err := c.typed.BatchV1().Jobs(namespace).Get(ctx, jobName, metav1.GetOptions{})
	if err == nil {
		for _, condition := range job.Status.Conditions {
			if condition.Type == batchv1.JobFailed && condition.Status == corev1.ConditionTrue {
				if condition.Reason != "" || condition.Message != "" {
					return JobFailure{JobReason: condition.Reason, Message: condition.Message}
				}
			}
		}
	}

	pod, podErr := c.JobPod(ctx, namespace, jobName)
	if podErr != nil || pod == nil {
		return JobFailure{}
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
		return failure
	}
	for _, status := range pod.Status.ContainerStatuses {
		if status.State.Terminated != nil {
			failure.ContainerName = status.Name
			failure.ContainerReason = status.State.Terminated.Reason
			failure.ContainerMessage = status.State.Terminated.Message
			failure.ContainerTerminated = true
			return failure
		}
	}
	return failure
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
	jobs := c.typed.BatchV1().Jobs(namespace)
	job, err := jobs.Get(ctx, jobName, metav1.GetOptions{})
	if apierrors.IsNotFound(err) {
		return nil
	}
	if err != nil {
		return fmt.Errorf("get Job %s/%s before deletion: %w", namespace, jobName, err)
	}
	if err := validateOwnership(job, ownership); err != nil {
		return fmt.Errorf("refuse to delete Job %s/%s: %w", namespace, jobName, err)
	}
	background := metav1.DeletePropagationBackground
	if err := jobs.Delete(ctx, jobName, metav1.DeleteOptions{PropagationPolicy: &background}); err != nil && !apierrors.IsNotFound(err) {
		return fmt.Errorf("delete Job %s/%s: %w", namespace, jobName, err)
	}
	selector := "job-name=" + jobName
	pods, err := c.typed.CoreV1().Pods(namespace).List(ctx, metav1.ListOptions{LabelSelector: selector})
	if err != nil {
		return fmt.Errorf("list pods for Job %s/%s: %w", namespace, jobName, err)
	}
	for _, pod := range pods.Items {
		if err := c.typed.CoreV1().Pods(namespace).Delete(ctx, pod.Name, metav1.DeleteOptions{}); err != nil && !apierrors.IsNotFound(err) {
			return fmt.Errorf("delete pod %s/%s for Job %s: %w", namespace, pod.Name, jobName, err)
		}
	}
	return poll(ctx, 2*time.Second, func() (bool, error) {
		remaining, err := c.typed.CoreV1().Pods(namespace).List(ctx, metav1.ListOptions{LabelSelector: selector})
		if err != nil {
			return false, err
		}
		return len(remaining.Items) == 0, nil
	})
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
	background := metav1.DeletePropagationBackground
	if err := jobs.Delete(ctx, name, metav1.DeleteOptions{PropagationPolicy: &background}); err != nil && !apierrors.IsNotFound(err) {
		return fmt.Errorf("delete Job %s/%s: %w", namespace, name, err)
	}
	return nil
}
