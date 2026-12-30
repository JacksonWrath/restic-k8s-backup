package kube

import (
	"context"
	"fmt"
	"time"

	batchv1 "k8s.io/api/batch/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
)

// LookupWorker checks for the exact Job and related Pods after an uncertain
// create response. It does not issue another create or remove any evidence.
func (c *Client) LookupWorker(ctx context.Context, spec WorkerSpec) (types.UID, error) {
	return c.lookupWorker(ctx, spec, nil)
}

// LookupRetryWorker recovers an interrupted UID write. An inventory hit
// pins the observed identity even if the Job disappears before the wait.
// A miss requires checking the name and surviving Pods without selectors.
func (c *Client) LookupRetryWorker(ctx context.Context, spec WorkerSpec, job *batchv1.Job) (types.UID, error) {
	return c.lookupWorker(ctx, spec, job)
}

func (c *Client) lookupWorker(ctx context.Context, spec WorkerSpec, job *batchv1.Job) (types.UID, error) {
	expected, err := BuildWorkerJob(spec)
	if err != nil {
		return "", err
	}
	if job == nil {
		job, err = c.typed.BatchV1().Jobs(spec.Namespace).Get(ctx, spec.Name, metav1.GetOptions{})
		if apierrors.IsNotFound(err) {
			_, err := c.pinnedWorkerPod(ctx, expected, "")
			return "", err
		}
		if err != nil {
			return "", fmt.Errorf("get worker Job %s/%s: %w", spec.Namespace, spec.Name, err)
		}
	}
	if job.UID == "" || job.Namespace != spec.Namespace || job.Name != spec.Name {
		return "", fmt.Errorf("worker Job %s/%s has inconsistent identity", spec.Namespace, spec.Name)
	}
	if err := validateManagedObject(job, spec.Identity.Instance, &spec.Identity); err != nil {
		return "", err
	}
	if err := validateWorkerJobCompatibility(job, expected); err != nil {
		return "", err
	}
	return job.UID, nil
}

// RetryWorkerResult checks for surviving Pods outside the Job selector
// before projecting a result. Cleanup would detect them too late.
func (c *Client) RetryWorkerResult(ctx context.Context, worker ManagedWorker) (TerminalResult, error) {
	pod, err := c.pinnedWorkerPod(ctx, worker.Job, worker.PodUID)
	if err != nil {
		return TerminalResult{}, err
	}
	if pod == nil || worker.PodUID == "" || pod.UID != worker.PodUID {
		return TerminalResult{}, fmt.Errorf("retry Pod for Job %s/%s disappeared or changed", worker.Job.Namespace, worker.Job.Name)
	}
	return c.WorkerResult(ctx, worker)
}

// DeletePinnedWorker can resume after either member of the pair disappeared.
// Even a surviving Pod must still show its exact controlling Job UID. Waiting
// for both objects keeps the first writer out of the retry's lifetime.
func (c *Client) DeletePinnedWorker(ctx context.Context, spec WorkerSpec, jobUID, podUID types.UID, interval time.Duration) error {
	if interval <= 0 || jobUID == "" || (spec.JobUID != "" && spec.JobUID != jobUID) {
		return fmt.Errorf("worker cleanup requires an exact Job UID and positive wait interval")
	}
	expected, err := BuildWorkerJob(spec)
	if err != nil {
		return err
	}
	expected.UID = jobUID
	jobs := c.typed.BatchV1().Jobs(spec.Namespace)
	pods := c.typed.CoreV1().Pods(spec.Namespace)
	deleting := false
	return managedPoll(ctx, interval, func() (bool, error) {
		job, err := jobs.Get(ctx, spec.Name, metav1.GetOptions{})
		jobGone := apierrors.IsNotFound(err)
		if !jobGone {
			if err != nil {
				return false, fmt.Errorf("get pinned Job %s/%s during cleanup: %w", spec.Namespace, spec.Name, err)
			}
			if job.UID != jobUID {
				return false, fmt.Errorf("pinned Job %s/%s was replaced", spec.Namespace, spec.Name)
			}
			if err := validateManagedObject(job, spec.Identity.Instance, &spec.Identity); err != nil {
				return false, err
			}
			if err := validateWorkerJobSpec(job, expected); err != nil {
				return false, err
			}
			if terminal, _ := managedJobCompletion(job.Status); !terminal || job.Status.Active != 0 {
				return false, fmt.Errorf("pinned Job %s/%s is not terminal", spec.Namespace, spec.Name)
			}
		}
		pod, err := c.pinnedWorkerPod(ctx, expected, podUID)
		if err != nil {
			return false, err
		}
		if pod != nil {
			if err := validateManagedObject(pod, spec.Identity.Instance, &spec.Identity); err != nil {
				return false, err
			}
			if !isTerminalPod(pod) || pod.UID == "" || (podUID != "" && pod.UID != podUID) {
				return false, fmt.Errorf("Pod %s/%s is not the pinned terminal Pod", pod.Namespace, pod.Name)
			}
			podUID = pod.UID
		}
		if jobGone && pod == nil {
			return true, nil
		}
		if deleting {
			return false, nil
		}
		if !jobGone && job.DeletionTimestamp == nil {
			foreground := metav1.DeletePropagationForeground
			opts := metav1.DeleteOptions{Preconditions: &metav1.Preconditions{UID: &jobUID}, PropagationPolicy: &foreground}
			if err := jobs.Delete(ctx, spec.Name, opts); err != nil && !apierrors.IsNotFound(err) {
				return false, fmt.Errorf("delete pinned Job %s/%s: %w", spec.Namespace, spec.Name, err)
			}
		}
		if pod != nil && pod.DeletionTimestamp == nil {
			opts := metav1.DeleteOptions{Preconditions: &metav1.Preconditions{UID: &podUID}}
			if err := pods.Delete(ctx, pod.Name, opts); err != nil && !apierrors.IsNotFound(err) {
				return false, fmt.Errorf("delete pinned Pod %s/%s: %w", spec.Namespace, pod.Name, err)
			}
		}
		deleting = true
		return false, nil
	})
}
