# Implementation Guide: Restic K8s Backup

This guide details the codebase structure, Go orchestrator CLI design, Kubernetes manifest setup via Jsonnet, and operations procedures (initialization and restoration) for the **restic-k8s-backup** application.

---

## 1. Directory Structure

The proposed project layout keeps the Go implementation separated from the deployment configurations:

```
restic-k8s-backup/
├── DESIGN.md                  # High-level architecture and lifecycle
├── IMPLEMENTATION.md          # Technical implementation details
├── Dockerfile                 # Multi-stage build for Go CLI & runtime container
├── go.mod                     # Go modules declaration
├── go.sum                     # Go modules checksums
├── cmd/
│   └── backup-orchestrator/
│       ├── main.go            # CLI entrypoint, argument parsing, config init
│       ├── orchestrator.go    # Backup loop, API requests, polling logic
│       └── cleanup.go         # Safe cleanup logic & startup garbage collection
└── jsonnet/
    ├── backup.jsonnet         # Core environment Jsonnet deployment definition
    └── main.jsonnet           # Entry point integrating with your app platform
```

---

## 2. Go CLI Design

The orchestrator is written in Go using the official `client-go` SDK. It executes the orchestration logic directly without requiring CRDs or complex managers.

### CLI Parameters

```bash
backup-orchestrator \
  --namespace="default" \
  --nfs-pvc-name="global-nfs-pvc" \
  --default-snapshot-class="rook-ceph-block" \
  --restic-secret-name="restic-repository-password" \
  --restic-secret-key="password" \
  --default-keep-daily=7 \
  --default-keep-weekly=4 \
  --max-concurrent-jobs=3 \
  --log-level="info" \
  --dry-run=false
```

### Go Implementation Blueprint

The following skeleton illustrates how the Go controller uses Kubernetes APIs to orchestrate snapshots, clones, and jobs with **state reconstruction** and **concurrency control**.

#### `cmd/backup-orchestrator/orchestrator.go`

```go
package main

import (
	"context"
	"fmt"
	"sync"
	"time"

	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/client-go/dynamic"
	"k8s.io/client-go/kubernetes"
)

type BackupConfig struct {
	Namespace             string
	NfsPvcName            string
	DefaultSnapshotClass  string
	ResticSecretName      string
	ResticSecretKey       string
	DefaultKeepDaily      int
	DefaultKeepWeekly     int
	MaxConcurrentJobs     int
	DryRun                bool
	CurrentJobName        string // Loaded via Downward API (JOB_NAME env var)
}

type BackupState string

const (
	StateSkipped      BackupState = "Skipped"      // Already completed in this execution run
	StateNoResources  BackupState = "NoResources"  // Start fresh
	StateSnapshotOnly BackupState = "SnapshotOnly" // Snapshot ready, no PVC clone
	StateCloneOnly    BackupState = "CloneOnly"    // Clone PVC provisioned, no Job
	StateJobActive    BackupState = "JobActive"    // Job running
	StateJobCompleted BackupState = "JobCompleted" // Job finished (Success/Failure)
)

type PipelineState struct {
	State        BackupState
	SnapshotName string
	ClonePvcName string
	JobName      string
	JobSucceeded bool
}

type Orchestrator struct {
	k8sClient     kubernetes.Interface
	dynamicClient dynamic.Interface
	config        BackupConfig
}

// Run scans PVCs and executes/resumes pipelines via a worker pool
func (o *Orchestrator) Run(ctx context.Context) error {
	// Fetch PVCs matching the target label
	pvcs, err := o.k8sClient.CoreV1().PersistentVolumeClaims(o.config.Namespace).List(ctx, metav1.ListOptions{
		LabelSelector: "backup.restic.io/enabled=true",
	})
	if err != nil {
		return fmt.Errorf("failed to list PVCs: %w", err)
	}

	// Initialize thread-safe concurrency control
	sem := make(chan struct{}, o.config.MaxConcurrentJobs)
	var wg sync.WaitGroup

	for _, pvc := range pvcs.Items {
		pvcCopy := pvc // Capture loop variable
		wg.Add(1)

		go func() {
			defer wg.Done()

			// Acquire concurrency slot
			select {
			case sem <- struct{}{}:
				defer func() { <-sem }()
			case <-ctx.Done():
				log.Warnf("Context cancelled before starting PVC %s", pvcCopy.Name)
				return
			}

			log.Infof("Reconciling backup pipeline for PVC: %s/%s", pvcCopy.Namespace, pvcCopy.Name)
			if err := o.reconcilePVC(ctx, &pvcCopy); err != nil {
				log.Errorf("Pipeline reconciliation failed for %s: %v", pvcCopy.Name, err)
			}
		}()
	}

	wg.Wait()
	return nil
}

// reconcilePVC detects active state and drives the pipeline to completion from that state
func (o *Orchestrator) reconcilePVC(ctx context.Context, pvc *corev1.PersistentVolumeClaim) error {
	// 1. Detect existing resources and reconstruct state
	state, err := o.detectPipelineState(ctx, pvc)
	if err != nil {
		return fmt.Errorf("failed to detect pipeline state: %w", err)
	}

	log.Infof("PVC %s is in state: %s", pvc.Name, state.State)

	if state.State == StateSkipped {
		log.Infof("Skipping PVC %s: already successfully backed up in run %s", pvc.Name, o.config.CurrentJobName)
		return nil
	}

	// Clean up resources if an error occurs mid-pipeline, or on successful completion
	defer func() {
		// Only run cleanup if the pipeline was completed (Job succeeded/failed)
		// Or if we exited with non-resumable errors before launching a Job
		o.cleanupCompletedResources(context.Background(), state)
	}()

	// 2. Drive State Machine
	switch state.State {
	case StateNoResources:
		state.SnapshotName = fmt.Sprintf("backup-snap-%s-%d", pvc.Name, time.Now().Unix())
		if err := o.createSnapshot(ctx, pvc, state.SnapshotName); err != nil {
			return err
		}
		fallthrough

	case StateSnapshotOnly:
		if err := o.waitForSnapshotReady(ctx, state.SnapshotName); err != nil {
			return err
		}
		state.ClonePvcName = fmt.Sprintf("backup-clone-%s-%d", pvc.Name, time.Now().Unix())
		if err := o.createClonePVC(ctx, pvc, state.SnapshotName, state.ClonePvcName); err != nil {
			return err
		}
		fallthrough

	case StateCloneOnly:
		if err := o.waitForPVCBound(ctx, state.ClonePvcName); err != nil {
			return err
		}
		state.JobName = fmt.Sprintf("backup-job-%s-%d", pvc.Name, time.Now().Unix())
		if err := o.runResticJob(ctx, pvc, state.ClonePvcName, state.JobName); err != nil {
			return err
		}
		fallthrough

	case StateJobActive:
		// Stream logs & wait for Job completion
		if err := o.waitForJobCompletion(ctx, state.JobName); err != nil {
			state.JobSucceeded = false
			return err
		}
		state.JobSucceeded = true
		fallthrough

	case StateJobCompleted:
		if state.State == StateJobCompleted {
			log.Infof("Job %s was already completed. Success: %t", state.JobName, state.JobSucceeded)
		}
		
		// 3. Stamp execution completion metadata onto the Source PVC if successful
		if state.JobSucceeded {
			if err := o.stampSourcePVCSucceeded(ctx, pvc); err != nil {
				log.Errorf("Failed to update annotations on source PVC %s: %v", pvc.Name, err)
			}
		}
	}

	return nil
}

// detectPipelineState queries Kubernetes for existing temporary resources and checks run annotations
func (o *Orchestrator) detectPipelineState(ctx context.Context, pvc *corev1.PersistentVolumeClaim) (*PipelineState, error) {
	// Check run annotations first to determine if we should skip
	if o.config.CurrentJobName != "" && pvc.Annotations != nil {
		if val, ok := pvc.Annotations["backup.restic.io/last-backup-run"]; ok && val == o.config.CurrentJobName {
			return &PipelineState{State: StateSkipped}, nil
		}
	}

	labelSelector := fmt.Sprintf("backup.restic.io/source-pvc=%s", pvc.Name)

	// 1. Check for existing Backup Jobs
	jobs, err := o.k8sClient.BatchV1().Jobs(pvc.Namespace).List(ctx, metav1.ListOptions{LabelSelector: labelSelector})
	if err == nil && len(jobs.Items) > 0 {
		activeJob := jobs.Items[0]
		
		// Determine if the Job has finished
		isCompleted := false
		succeeded := false
		for _, cond := range activeJob.Status.Conditions {
			if (cond.Type == batchv1.JobComplete && cond.Status == corev1.ConditionTrue) ||
				(cond.Type == batchv1.JobFailed && cond.Status == corev1.ConditionTrue) {
				isCompleted = true
				succeeded = cond.Type == batchv1.JobComplete
				break
			}
		}
		if activeJob.Status.Succeeded > 0 {
			isCompleted = true
			succeeded = true
		} else if activeJob.Status.Failed > 0 {
			isCompleted = true
			succeeded = false
		}

		state := StateJobActive
		if isCompleted {
			state = StateJobCompleted
		}

		return &PipelineState{
			State:        state,
			JobName:      activeJob.Name,
			ClonePvcName: o.getCloneNameFromLabels(activeJob.Labels),
			SnapshotName: o.getSnapshotNameFromLabels(activeJob.Labels),
			JobSucceeded: succeeded,
		}, nil
	}

	// 2. Check for existing Clone PVCs
	clones, err := o.k8sClient.CoreV1().PersistentVolumeClaims(pvc.Namespace).List(ctx, metav1.ListOptions{LabelSelector: labelSelector})
	if err == nil && len(clones.Items) > 0 {
		activeClone := clones.Items[0]
		return &PipelineState{
			State:        StateCloneOnly,
			ClonePvcName: activeClone.Name,
			SnapshotName: o.getSnapshotNameFromLabels(activeClone.Labels),
		}, nil
	}

	// 3. Check for existing VolumeSnapshots
	gvr := schema.GroupVersionResource{Group: "snapshot.storage.k8s.io", Version: "v1", Resource: "volumesnapshots"}
	snapshots, err := o.dynamicClient.Resource(gvr).Namespace(pvc.Namespace).List(ctx, metav1.ListOptions{LabelSelector: labelSelector})
	if err == nil && len(snapshots.Items) > 0 {
		activeSnap := snapshots.Items[0]
		return &PipelineState{
			State:        StateSnapshotOnly,
			SnapshotName: activeSnap.GetName(),
		}, nil
	}

	// 4. Default to starting from scratch
	return &PipelineState{State: StateNoResources}, nil
}

// stampSourcePVCSucceeded adds metadata annotations to source PVC upon successful execution run
func (o *Orchestrator) stampSourcePVCSucceeded(ctx context.Context, pvc *corev1.PersistentVolumeClaim) error {
	if o.config.DryRun || o.config.CurrentJobName == "" {
		return nil
	}
	
	// Create patches to update the annotations block of the PVC
	annotations := pvc.Annotations
	if annotations == nil {
		annotations = make(map[string]string)
	}
	annotations["backup.restic.io/last-backup-run"] = o.config.CurrentJobName
	annotations["backup.restic.io/last-backup-timestamp"] = time.Now().Format(time.RFC3339)
	annotations["backup.restic.io/last-backup-status"] = "Succeeded"
	
	pvc.Annotations = annotations
	_, err := o.k8sClient.CoreV1().PersistentVolumeClaims(pvc.Namespace).Update(ctx, pvc, metav1.UpdateOptions{})
	return err
}
```

---

## 3. Jsonnet Deployment Manifests

This section presents the Jsonnet layout designed to define the `CronJob`, `RBAC` policies, and configuration settings required to deploy the backup orchestrator.

#### `jsonnet/backup.jsonnet`

```jsonnet
// backup.jsonnet
// Restic PVC Backup Orchestrator Manifest Generator
local kube = {
  Namespace(name): { apiVersion: 'v1', kind: 'Namespace', metadata: { name: name } },
  ServiceAccount(name, ns): {
    apiVersion: 'v1',
    kind: 'ServiceAccount',
    metadata: { name: name, namespace: ns },
  },
  ClusterRole(name, rules): {
    apiVersion: 'rbac.authorization.k8s.io/v1',
    kind: 'ClusterRole',
    metadata: { name: name },
    rules: rules,
  },
  ClusterRoleBinding(name, roleRef, subjects): {
    apiVersion: 'rbac.authorization.k8s.io/v1',
    kind: 'ClusterRoleBinding',
    metadata: { name: name },
    roleRef: roleRef,
    subjects: subjects,
  },
  CronJob(name, ns, spec): {
    apiVersion: 'batch/v1',
    kind: 'CronJob',
    metadata: { name: name, namespace: ns },
    spec: spec,
  },
};

{
  backupOrchestrator(
    namespace='backup-system',
    nfsPvcName='global-nfs-pvc',
    snapshotClass='rook-ceph-block',
    resticSecretName='restic-repository-password',
    resticSecretKey='password',
    schedule='0 2 * * *', // Run at 2:00 AM daily
    maxConcurrentJobs=3,
    image='homelab/backup-orchestrator:latest'
  ): {
    local name = 'backup-orchestrator',

    serviceAccount: kube.ServiceAccount(name, namespace),

    clusterRole: kube.ClusterRole(name + '-role', [
      {
        apiGroups: [''],
        resources: ['persistentvolumeclaims'],
        verbs: ['get', 'list', 'create', 'update', 'delete'],
      },
      {
        apiGroups: [''],
        resources: ['secrets'],
        verbs: ['get'],
      },
      {
        apiGroups: [''],
        resources: ['pods', 'pods/log'],
        verbs: ['get', 'list'],
      },
      {
        apiGroups: ['batch'],
        resources: ['jobs'],
        verbs: ['get', 'list', 'create', 'delete'],
      },
      {
        apiGroups: ['snapshot.storage.k8s.io'],
        resources: ['volumesnapshots'],
        verbs: ['get', 'list', 'create', 'delete'],
      },
    ]),

    clusterRoleBinding: kube.ClusterRoleBinding(
      name + '-binding',
      { apiGroup: 'rbac.authorization.k8s.io', kind: 'ClusterRole', name: name + '-role' },
      [{ kind: 'ServiceAccount', name: name, namespace: namespace }]
    ),

    cronJob: kube.CronJob(name, namespace, {
      schedule: schedule,
      concurrencyPolicy: 'Forbid',
      jobTemplate: {
        spec: {
          template: {
            spec: {
              serviceAccountName: name,
              restartPolicy: 'OnFailure',
              containers: [
                {
                  name: name,
                  image: image,
                  env: [
                    {
                      name: 'JOB_NAME',
                      valueFrom: {
                        fieldRef: {
                          fieldPath: 'metadata.labels[\'job-name\']',
                        },
                      },
                    },
                  ],
                  args: [
                    '--namespace=' + namespace,
                    '--nfs-pvc-name=' + nfsPvcName,
                    '--default-snapshot-class=' + snapshotClass,
                    '--restic-secret-name=' + resticSecretName,
                    '--restic-secret-key=' + resticSecretKey,
                    '--max-concurrent-jobs=' + maxConcurrentJobs,
                  ],
                },
              ],
            },
          },
        },
      },
    }),
  },
}
```


---

## 4. Restic Repository Operations

### Precreated Password Secret
Before running backups, create a Kubernetes Secret in the orchestrator namespace. The orchestrator requires this Secret to already exist and will fail immediately if the Secret or the configured key is missing.

```yaml
apiVersion: v1
kind: Secret
metadata:
  name: restic-repository-password
  namespace: backup-system
type: Opaque
stringData:
  password: "super-secure-restic-password"
```

This project does not create the Secret for you. It is expected to be provisioned by your infrastructure workflow ahead of time. The orchestrator reads the Secret once, validates the configured key, and then passes the resolved password into each backup Job as the `RESTIC_PASSWORD` environment variable.

### Automatic Initialization
When launching the backup Job, the runner runs the following script dynamically:

```bash
# Check if config file exists in the specific NFS subfolder
if ! restic -r /mnt/restic-nfs/repos/${TARGET_NS}-${TARGET_PVC} cat config >/dev/null 2>&1; then
    echo "Initializing new restic repository on NFS..."
    restic -r /mnt/restic-nfs/repos/${TARGET_NS}-${TARGET_PVC} init
else
    echo "Restic repository already exists. Skipping initialization."
fi
```

---

## 5. Restore Walkthrough

Restoring data is a manual operation designed to be explicit and safe.

### Step 1: Create a Restore PVC
To restore your application data, define a new `PersistentVolumeClaim` (e.g. `postgresql-restore-pvc`). Ensure the size is equal to or greater than the size of the backed-up dataset.

### Step 2: Deploy the Restore Job
Create a one-off Kubernetes Job matching the following manifest:

```yaml
apiVersion: batch/v1
kind: Job
metadata:
  name: restore-postgresql-data
  namespace: default
spec:
  template:
    spec:
      restartPolicy: Never
      volumes:
        - name: restore-volume
          persistentVolumeClaim:
            claimName: postgresql-restore-pvc
        - name: nfs-volume
          persistentVolumeClaim:
            claimName: global-nfs-pvc
      containers:
        - name: restic-restore
          image: restic/restic:latest
          volumeMounts:
            - name: restore-volume
              mountPath: /target
            - name: nfs-volume
              mountPath: /mnt/restic-nfs
          env:
            - name: RESTIC_REPOSITORY
              value: "/mnt/restic-nfs/repos/default-postgresql-data-pvc"
            - name: RESTIC_PASSWORD
              valueFrom:
                secretKeyRef:
                  name: restic-repository-password
                  key: password
          command: ["/bin/sh", "-c"]
          args:
            - |
              # List available snapshots
              echo "Available snapshots:"
              restic snapshots
              
              # Restore the latest snapshot
              echo "Restoring latest snapshot to /target..."
              restic restore latest --target /
              
              # Ensure sync to disk
              sync
              echo "Restore completed successfully!"
```

### Step 3: Verification & Go-Live
1. Verify the pod completed successfully: `kubectl logs job/restore-postgresql-data`.
2. Delete the Restore Job.
3. Update your Jsonnet applications to point their volume configurations to `postgresql-restore-pvc`.
4. Deploy the application updates and confirm the data is correctly read.
