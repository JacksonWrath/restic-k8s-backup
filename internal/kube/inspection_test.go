package kube

import (
	"context"
	"encoding/json"
	"strings"
	"testing"
	"time"

	"github.com/daleajackson/restic-k8s-backup/internal/repository"
	"github.com/daleajackson/restic-k8s-backup/internal/run"
	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/kubernetes/fake"
	k8stesting "k8s.io/client-go/testing"
)

func kubeInspectionRequest(t *testing.T, identity ManagedIdentity) repository.InspectionRequest {
	t.Helper()
	ref, err := repository.NewRepositoryRef(identity.Instance, "apps", identity.SourcePVC)
	if err != nil {
		t.Fatal(err)
	}
	return repository.InspectionRequest{Version: repository.InspectionVersion, RunID: identity.RunID, Operation: identity.Operation, Repository: ref}
}

func kubeInspectionSpec(t *testing.T) InspectionJobSpec {
	t.Helper()
	identity := testIdentity(t, run.OperationBackup)
	request := kubeInspectionRequest(t, identity)
	encoded, err := json.Marshal(request)
	if err != nil {
		t.Fatal(err)
	}
	return InspectionJobSpec{Name: "inspect", Namespace: "apps", Identity: identity, Request: request, Image: "example/worker@sha256:abc", Args: []string{"inspect"}, Env: []corev1.EnvVar{{Name: "RESTIC_INSPECTION_REQUEST", Value: string(encoded)}, {Name: "RESTIC_INSPECTION_MOUNT_ROOT", Value: NFSMountPath}}, ActiveDeadline: time.Minute}
}

func TestInspectionJobIsNFSOnlyReadOnlyAndHasLifecycle(t *testing.T) {
	spec := kubeInspectionSpec(t)
	job, err := BuildInspectionJob(spec)
	if err != nil {
		t.Fatal(err)
	}
	container := job.Spec.Template.Spec.Containers[0]
	if len(job.Spec.Template.Spec.Volumes) != 1 || len(container.VolumeMounts) != 1 || !job.Spec.Template.Spec.Volumes[0].PersistentVolumeClaim.ReadOnly || !container.VolumeMounts[0].ReadOnly {
		t.Fatalf("inspection volumes = %#v / %#v, want only read-only NFS", job.Spec.Template.Spec.Volumes, container.VolumeMounts)
	}
	if job.Spec.BackoffLimit == nil || *job.Spec.BackoffLimit != 0 || job.Spec.ActiveDeadlineSeconds == nil || *job.Spec.ActiveDeadlineSeconds != 60 || job.Spec.Template.Spec.RestartPolicy != corev1.RestartPolicyNever || container.ImagePullPolicy != corev1.PullIfNotPresent {
		t.Fatalf("inspection lifecycle = %#v", job.Spec)
	}
	if container.TerminationMessagePath != run.TerminationLogPath || envNamed(container.Env, "RESTIC_PASSWORD") == nil {
		t.Fatalf("inspection termination or secret contract = %#v", container)
	}
}

func TestInspectionJobCollisionAndResultUseExactPodOwnership(t *testing.T) {
	spec := kubeInspectionSpec(t)
	expected, err := BuildInspectionJob(spec)
	if err != nil {
		t.Fatal(err)
	}
	expected.UID = types.UID("job-uid")
	client := fake.NewSimpleClientset(expected)
	kubeClient := NewClient(client, nil)
	if _, err := kubeClient.CreateInspectionJob(context.Background(), spec); err != nil {
		t.Fatalf("matching collision = %v", err)
	}

	result := repository.InspectionResult{Version: repository.InspectionVersion, RunID: spec.Request.RunID, Operation: spec.Request.Operation, Repository: spec.Request.Repository, Status: repository.InspectionRepositoryAbsent}
	encoded, err := repository.EncodeInspectionResult(result)
	if err != nil {
		t.Fatal(err)
	}
	pod := controlledWorkerPod("inspect-pod", expected)
	pod.Status.ContainerStatuses = []corev1.ContainerStatus{{Name: WorkerContainerName, State: corev1.ContainerState{Terminated: &corev1.ContainerStateTerminated{Message: string(encoded)}}}}
	if _, err := client.CoreV1().Pods("apps").Create(context.Background(), pod, metav1.CreateOptions{}); err != nil {
		t.Fatal(err)
	}
	if _, observed, err := kubeClient.ObserveInspectionJob(context.Background(), spec); err != nil || observed.Name != pod.Name {
		t.Fatalf("observe inspection = %#v, %v", observed, err)
	}
	got, err := kubeClient.InspectionResult(context.Background(), spec)
	if err != nil || got.Status != repository.InspectionRepositoryAbsent {
		t.Fatalf("inspection result = %#v, %v", got, err)
	}
	second := controlledWorkerPod("other", expected)
	if _, err := client.CoreV1().Pods("apps").Create(context.Background(), second, metav1.CreateOptions{}); err != nil {
		t.Fatal(err)
	}
	if _, err := kubeClient.InspectionResult(context.Background(), spec); err == nil || !strings.Contains(err.Error(), "2 controlled Pods") {
		t.Fatalf("ambiguous inspection Pod error = %v", err)
	}
}

func TestInspectionFacadeRejectsIncompatibleCollisionResultAndDeletion(t *testing.T) {
	spec := kubeInspectionSpec(t)
	expected, err := BuildInspectionJob(spec)
	if err != nil {
		t.Fatal(err)
	}
	expected.UID = types.UID("job-uid")
	expected.Spec.Template.Spec.Containers[0].Image = "other@sha256:def"
	pod := controlledWorkerPod("inspect-pod", expected)
	client := fake.NewSimpleClientset(expected, pod)
	kubeClient := NewClient(client, nil)
	if _, err := kubeClient.CreateInspectionJob(context.Background(), spec); err == nil || !strings.Contains(err.Error(), "incompatible immutable") {
		t.Fatalf("incompatible collision error = %v", err)
	}
	if _, err := kubeClient.InspectionResult(context.Background(), spec); err == nil || !strings.Contains(err.Error(), "incompatible immutable") {
		t.Fatalf("incompatible result error = %v", err)
	}
	if err := kubeClient.DeleteInspectionJob(context.Background(), spec); err == nil || !strings.Contains(err.Error(), "incompatible immutable") {
		t.Fatalf("incompatible deletion error = %v", err)
	}
	assertNoDeleteActions(t, client.Actions())
}

func TestInspectionJobCompatibilityAcceptsServerDefaultsAndRejectsChanges(t *testing.T) {
	spec := kubeInspectionSpec(t)
	expected, err := BuildInspectionJob(spec)
	if err != nil {
		t.Fatal(err)
	}
	defaulted := serverDefaultedInspectionJob(expected)
	if err := validateInspectionJobCompatibility(defaulted, expected); err != nil {
		t.Fatalf("server-defaulted Job compatibility = %v", err)
	}
	client := fake.NewSimpleClientset(defaulted)
	kubeClient := NewClient(client, nil)
	if _, err := kubeClient.CreateInspectionJob(context.Background(), spec); err != nil {
		t.Fatalf("server-defaulted collision was not reusable: %v", err)
	}
	pod := controlledWorkerPod("defaulted-pod", defaulted)
	if _, err := client.CoreV1().Pods(spec.Namespace).Create(context.Background(), pod, metav1.CreateOptions{}); err != nil {
		t.Fatal(err)
	}
	if _, _, err := kubeClient.ObserveInspectionJob(context.Background(), spec); err != nil {
		t.Fatalf("server-defaulted observation = %v", err)
	}
	if err := kubeClient.DeleteInspectionJob(context.Background(), spec); err != nil {
		t.Fatalf("server-defaulted deletion = %v", err)
	}
	foundForegroundDelete := false
	for _, action := range client.Actions() {
		if !action.Matches("delete", "jobs") {
			continue
		}
		policy := action.(k8stesting.DeleteAction).GetDeleteOptions().PropagationPolicy
		foundForegroundDelete = policy != nil && *policy == metav1.DeletePropagationForeground
	}
	if !foundForegroundDelete {
		t.Fatal("inspection Job deletion did not use foreground propagation")
	}

	for _, test := range []struct {
		name   string
		mutate func(*batchv1.Job)
	}{
		{"parallelism", func(job *batchv1.Job) { value := int32(2); job.Spec.Parallelism = &value }},
		{"suspended", func(job *batchv1.Job) { value := true; job.Spec.Suspend = &value }},
		{"changed selector", func(job *batchv1.Job) { job.Spec.Selector.MatchLabels[batchv1.ControllerUidLabel] = "other" }},
		{"unexpected selector label", func(job *batchv1.Job) { job.Spec.Selector.MatchLabels["unexpected"] = "value" }},
		{"selector label missing from template", func(job *batchv1.Job) { delete(job.Spec.Template.Labels, batchv1.ControllerUidLabel) }},
		{"generated UID label differs", func(job *batchv1.Job) { job.Spec.Template.Labels["controller-uid"] = "other" }},
		{"wrong generated UID label", func(job *batchv1.Job) { job.Spec.Template.Labels[batchv1.ControllerUidLabel] = "other" }},
		{"generated Job name label differs", func(job *batchv1.Job) { job.Spec.Template.Labels["job-name"] = "other" }},
		{"wrong generated Job name label", func(job *batchv1.Job) { job.Spec.Template.Labels[batchv1.JobNameLabel] = "other" }},
		{"missing generated Job name labels", func(job *batchv1.Job) {
			delete(job.Spec.Template.Labels, batchv1.JobNameLabel)
		}},
		{"backoff limit per index", func(job *batchv1.Job) { value := int32(1); job.Spec.BackoffLimitPerIndex = &value }},
		{"max failed indexes", func(job *batchv1.Job) { value := int32(1); job.Spec.MaxFailedIndexes = &value }},
		{"pod replacement policy", func(job *batchv1.Job) { value := batchv1.Failed; job.Spec.PodReplacementPolicy = &value }},
		{"extra volume", func(job *batchv1.Job) {
			job.Spec.Template.Spec.Volumes = append(job.Spec.Template.Spec.Volumes, corev1.Volume{Name: "extra"})
		}},
		{"changed claim", func(job *batchv1.Job) { job.Spec.Template.Spec.Volumes[0].PersistentVolumeClaim.ClaimName = "other" }},
		{"changed image", func(job *batchv1.Job) { job.Spec.Template.Spec.Containers[0].Image = "other@sha256:def" }},
		{"changed image pull policy", func(job *batchv1.Job) { job.Spec.Template.Spec.Containers[0].ImagePullPolicy = corev1.PullAlways }},
		{"changed args", func(job *batchv1.Job) { job.Spec.Template.Spec.Containers[0].Args = []string{"backup"} }},
		{"changed request env", func(job *batchv1.Job) { job.Spec.Template.Spec.Containers[0].Env[0].Value = "{}" }},
		{"extra env", func(job *batchv1.Job) {
			job.Spec.Template.Spec.Containers[0].Env = append(job.Spec.Template.Spec.Containers[0].Env, corev1.EnvVar{Name: "EXTRA", Value: "value"})
		}},
		{"extra mount", func(job *batchv1.Job) {
			job.Spec.Template.Spec.Containers[0].VolumeMounts = append(job.Spec.Template.Spec.Containers[0].VolumeMounts, corev1.VolumeMount{Name: "extra", MountPath: "/extra"})
		}},
		{"sidecar", func(job *batchv1.Job) {
			job.Spec.Template.Spec.Containers = append(job.Spec.Template.Spec.Containers, corev1.Container{Name: "sidecar"})
		}},
		{"init container", func(job *batchv1.Job) {
			job.Spec.Template.Spec.InitContainers = append(job.Spec.Template.Spec.InitContainers, corev1.Container{Name: "init"})
		}},
		{"changed password secret", func(job *batchv1.Job) {
			job.Spec.Template.Spec.Containers[0].Env[2].ValueFrom.SecretKeyRef.Key = "other"
		}},
		{"changed deadline", func(job *batchv1.Job) { value := int64(2); job.Spec.ActiveDeadlineSeconds = &value }},
		{"Pod active deadline", func(job *batchv1.Job) { value := int64(2); job.Spec.Template.Spec.ActiveDeadlineSeconds = &value }},
		{"deprecated service account", func(job *batchv1.Job) { job.Spec.Template.Spec.DeprecatedServiceAccount = "other" }},
		{"priority", func(job *batchv1.Job) { value := int32(1); job.Spec.Template.Spec.Priority = &value }},
		{"readiness gates", func(job *batchv1.Job) {
			job.Spec.Template.Spec.ReadinessGates = []corev1.PodReadinessGate{{ConditionType: "ready.example.test"}}
		}},
		{"overhead", func(job *batchv1.Job) {
			job.Spec.Template.Spec.Overhead = corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("1")}
		}},
		{"topology spread constraints", func(job *batchv1.Job) {
			job.Spec.Template.Spec.TopologySpreadConstraints = []corev1.TopologySpreadConstraint{{MaxSkew: 1, TopologyKey: "zone", WhenUnsatisfiable: corev1.DoNotSchedule}}
		}},
		{"set hostname as FQDN", func(job *batchv1.Job) { value := true; job.Spec.Template.Spec.SetHostnameAsFQDN = &value }},
		{"OS", func(job *batchv1.Job) { job.Spec.Template.Spec.OS = &corev1.PodOS{Name: corev1.Linux} }},
		{"host users", func(job *batchv1.Job) { value := false; job.Spec.Template.Spec.HostUsers = &value }},
		{"scheduling gates", func(job *batchv1.Job) {
			job.Spec.Template.Spec.SchedulingGates = []corev1.PodSchedulingGate{{Name: "wait.example.test"}}
		}},
		{"extra template label", func(job *batchv1.Job) { job.Spec.Template.Labels["unexpected"] = "value" }},
	} {
		t.Run(test.name, func(t *testing.T) {
			actual := serverDefaultedInspectionJob(expected)
			test.mutate(actual)
			if err := validateInspectionJobCompatibility(actual, expected); err == nil {
				t.Fatal("incompatible inspection Job was accepted")
			}
		})
	}
}

func serverDefaultedInspectionJob(expected *batchv1.Job) *batchv1.Job {
	job := expected.DeepCopy()
	job.UID = types.UID("job-uid")
	parallelism, completions := int32(1), int32(1)
	job.Spec.Parallelism, job.Spec.Completions = &parallelism, &completions
	manualSelector, suspend := false, false
	completionMode := batchv1.NonIndexedCompletion
	podReplacementPolicy := batchv1.TerminatingOrFailed
	job.Spec.ManualSelector, job.Spec.Suspend, job.Spec.CompletionMode, job.Spec.PodReplacementPolicy = &manualSelector, &suspend, &completionMode, &podReplacementPolicy
	uid := string(job.UID)
	job.Spec.Selector = &metav1.LabelSelector{MatchLabels: map[string]string{batchv1.ControllerUidLabel: uid}}
	job.Spec.Template.Labels["controller-uid"] = uid
	job.Spec.Template.Labels[batchv1.ControllerUidLabel] = uid
	job.Spec.Template.Labels["job-name"] = job.Name
	job.Spec.Template.Labels[batchv1.JobNameLabel] = job.Name
	pod := &job.Spec.Template.Spec
	pod.ServiceAccountName = "default"
	pod.DeprecatedServiceAccount = "default"
	pod.DNSPolicy = corev1.DNSClusterFirst
	pod.SchedulerName = corev1.DefaultSchedulerName
	grace := int64(30)
	pod.TerminationGracePeriodSeconds = &grace
	pod.SecurityContext = &corev1.PodSecurityContext{}
	enableServiceLinks := true
	pod.EnableServiceLinks = &enableServiceLinks
	preemptionPolicy := corev1.PreemptLowerPriority
	pod.PreemptionPolicy = &preemptionPolicy
	return job
}

func TestListManagedWorkFailsClosedForActiveInspectionPods(t *testing.T) {
	newInspection := func(t *testing.T) (*batchv1.Job, InspectionJobSpec) {
		t.Helper()
		spec := kubeInspectionSpec(t)
		job, err := BuildInspectionJob(spec)
		if err != nil {
			t.Fatal(err)
		}
		job.UID = types.UID("job-uid")
		return job, spec
	}
	t.Run("active exact pod is inventoried", func(t *testing.T) {
		job, _ := newInspection(t)
		pod := controlledInspectionPod("inspect-pod", job)
		pod.Spec.Volumes = append(pod.Spec.Volumes, corev1.Volume{Name: "kube-api-access-test", VolumeSource: corev1.VolumeSource{Projected: &corev1.ProjectedVolumeSource{}}})
		pod.Spec.Containers[0].VolumeMounts = append(pod.Spec.Containers[0].VolumeMounts, corev1.VolumeMount{Name: "kube-api-access-test", MountPath: "/var/run/secrets/kubernetes.io/serviceaccount", ReadOnly: true})
		client := fake.NewSimpleClientset(job, pod)
		managed, err := NewClient(client, nil).ListManagedWork(context.Background(), "apps", WorkerSelector{Instance: testInstance, SourcePVC: "data", Operation: run.OperationBackup})
		if err != nil || len(managed.Inspections) != 1 || managed.Inspections[0].Job.Name != job.Name || len(managed.Workers) != 0 {
			t.Fatalf("managed work = %#v, %v", managed, err)
		}
	})
	t.Run("terminal orphan does not reserve capacity", func(t *testing.T) {
		job, _ := newInspection(t)
		pod := controlledInspectionPod("terminal", job)
		pod.Status.Phase = corev1.PodSucceeded
		client := fake.NewSimpleClientset(pod)
		managed, err := NewClient(client, nil).ListManagedWork(context.Background(), "apps", WorkerSelector{Instance: testInstance})
		if err != nil || len(managed.Inspections) != 0 || len(managed.Workers) != 0 {
			t.Fatalf("terminal orphan managed work = %#v, %v", managed, err)
		}
	})
	t.Run("active orphan fails closed", func(t *testing.T) {
		job, _ := newInspection(t)
		pod := controlledInspectionPod("orphan", job)
		client := fake.NewSimpleClientset(pod)
		_, err := NewClient(client, nil).ListManagedWork(context.Background(), "apps", WorkerSelector{Instance: testInstance})
		if err == nil || !strings.Contains(err.Error(), "inventoried exact Job UID") {
			t.Fatalf("orphan inspection error = %v", err)
		}
	})
	t.Run("selector excludes another source PVC", func(t *testing.T) {
		job, _ := newInspection(t)
		pod := controlledInspectionPod("other-source", job)
		pod.Labels[run.LabelSourcePVC] = "other"
		client := fake.NewSimpleClientset(pod)
		managed, err := NewClient(client, nil).ListManagedWork(context.Background(), "apps", WorkerSelector{Instance: testInstance, SourcePVC: "data"})
		if err != nil || len(managed.Inspections) != 0 || len(managed.Workers) != 0 {
			t.Fatalf("other source selector = %#v, %v", managed, err)
		}
	})
	t.Run("mismatched owner fails closed", func(t *testing.T) {
		job, _ := newInspection(t)
		pod := controlledInspectionPod("mismatched", job)
		pod.OwnerReferences[0].UID = types.UID("other")
		client := fake.NewSimpleClientset(job, pod)
		_, err := NewClient(client, nil).ListManagedWork(context.Background(), "apps", WorkerSelector{Instance: testInstance})
		if err == nil || !strings.Contains(err.Error(), "inventoried exact Job UID") {
			t.Fatalf("mismatched inspection owner error = %v", err)
		}
	})
	t.Run("mismatched identity fails closed", func(t *testing.T) {
		job, _ := newInspection(t)
		pod := controlledInspectionPod("mismatched", job)
		pod.Labels[run.LabelSourcePVC] = "other"
		client := fake.NewSimpleClientset(job, pod)
		_, err := NewClient(client, nil).ListManagedWork(context.Background(), "apps", WorkerSelector{Instance: testInstance})
		if err == nil || !strings.Contains(err.Error(), "identity does not match") {
			t.Fatalf("mismatched inspection identity error = %v", err)
		}
	})
	t.Run("duplicate exact pods fail closed", func(t *testing.T) {
		job, _ := newInspection(t)
		one, two := controlledInspectionPod("one", job), controlledInspectionPod("two", job)
		client := fake.NewSimpleClientset(job, one, two)
		_, err := NewClient(client, nil).ListManagedWork(context.Background(), "apps", WorkerSelector{Instance: testInstance})
		if err == nil || !strings.Contains(err.Error(), "multiple Pods") {
			t.Fatalf("duplicate inspection Pods error = %v", err)
		}
	})
	t.Run("terminal Job with active Pod fails closed", func(t *testing.T) {
		job, _ := newInspection(t)
		job.Status.Succeeded = 1
		pod := controlledInspectionPod("active", job)
		client := fake.NewSimpleClientset(job, pod)
		_, err := NewClient(client, nil).ListManagedWork(context.Background(), "apps", WorkerSelector{Instance: testInstance})
		if err == nil || !strings.Contains(err.Error(), "terminal Job") {
			t.Fatalf("terminal inspection Job error = %v", err)
		}
	})
}

func controlledInspectionPod(name string, job *batchv1.Job) *corev1.Pod {
	pod := controlledWorkerPod(name, job)
	pod.Spec = *job.Spec.Template.Spec.DeepCopy()
	return pod
}

func TestListManagedWorkClassifiesInspectionAndWorkerJobs(t *testing.T) {
	spec := kubeInspectionSpec(t)
	inspection, err := BuildInspectionJob(spec)
	if err != nil {
		t.Fatal(err)
	}
	worker, err := BuildWorkerJob(WorkerSpec{Name: "backup", Namespace: "apps", Identity: testIdentity(t, run.OperationBackup), Image: "example/worker@sha256:abc", Args: []string{"backup"}, ActiveDeadline: time.Minute, ClonePVCName: "clone"})
	if err != nil {
		t.Fatal(err)
	}
	client := fake.NewSimpleClientset(inspection, worker)
	kubeClient := NewClient(client, nil)
	managed, err := kubeClient.ListManagedWork(context.Background(), "apps", WorkerSelector{Instance: testInstance})
	if err != nil || len(managed.Inspections) != 1 || managed.Inspections[0].Job.Name != "inspect" || len(managed.Workers) != 1 || managed.Workers[0].Job.Name != "backup" {
		t.Fatalf("managed work = %#v, %v", managed, err)
	}
}
