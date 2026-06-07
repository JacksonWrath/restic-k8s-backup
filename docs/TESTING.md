# Local Cluster Testing Guide (Minikube)

This document provides a step-by-step validation guide for testing the **restic-k8s-backup** application locally in a `minikube` cluster. It includes NFS storage simulation, CSI volume snapshot configuration, test applications, and E2E test scenarios.

---

## Single-Command E2E Run

For the common happy-path validation, use the script below:

```bash
./testing/minikube/run-e2e.sh
```

What it does:
- Starts or reuses a `minikube` cluster with the CSI snapshot addons enabled
- Applies the test fixtures under `testing/minikube/`
- Builds `homelab/backup-orchestrator:local` and loads it into minikube
- Renders and applies the backup CronJob from Jsonnet
- Triggers a one-off backup job and verifies the success annotations
- Runs the restore validation job and compares restored file hashes with the source PVC

The script works with its built-in defaults. If `jsonnet` is installed it renders `testing/minikube/deploy.jsonnet`; otherwise it falls back to the checked-in `testing/minikube/deploy.json` and rewrites the image reference automatically, so no manifest edits are required before running it.

Useful overrides:
- `MINIKUBE_PROFILE=my-profile ./testing/minikube/run-e2e.sh`
- `IMAGE_TAG=dev ./testing/minikube/run-e2e.sh`
- `RUN_RESTORE_TEST=0 ./testing/minikube/run-e2e.sh`

The detailed sections below are still useful when you want to run or debug the same flow manually.

---

## 1. Minikube CSI Setup

Minikube's default hostpath storage driver does not support snapshots or cloning. We must enable the **CSI Hostpath Driver** to support these operations.

### Step 1: Start Minikube
Start Minikube with sufficient resources (recommended: 3 CPUs, 4GB RAM):
```bash
minikube start --cpus=3 --memory=4096 --driver=docker
```

### Step 2: Enable Snapshot Addons
Run the commands below to deploy the Kubernetes Snapshot Controller, VolumeSnapshot CRDs, and the CSI Hostpath Driver:
```bash
minikube addons enable volumesnapshots
minikube addons enable csi-hostpath-driver
```

Verify that the snapshot controller pods and hostpath driver pods are running:
```bash
kubectl get pods -n kube-system | grep -E "snapshot|csi-hostpath"
```

Verify that the storage class `csi-hostpath-sc` is available:
```bash
kubectl get storageclass
```

### Step 3: Create the VolumeSnapshotClass
Create a `VolumeSnapshotClass` manifest pointing to the CSI Hostpath driver:

```yaml
# csi-hostpath-snapshotclass.yaml
apiVersion: snapshot.storage.k8s.io/v1
kind: VolumeSnapshotClass
metadata:
  name: csi-hostpath-snapclass
driver: hostpath.csi.k8s.io
deletionPolicy: Delete
```

Apply the manifest:
```bash
kubectl apply -f csi-hostpath-snapshotclass.yaml
```

---

## 2. Simulate External NFS Storage

To test the restic backup targets locally without mounting an actual NFS server, we will provision a cluster `PersistentVolume` using the `hostPath` type. This maps backup targets to a local directory `/tmp/restic-nfs-test` inside the Minikube node.

Create the simulated NFS storage resources:

```yaml
# local-nfs-simulation.yaml
apiVersion: v1
kind: PersistentVolume
metadata:
  name: local-nfs-pv
spec:
  capacity:
    storage: 5Gi
  volumeMode: Filesystem
  accessModes:
    - ReadWriteMany
  persistentVolumeReclaimPolicy: Retain
  storageClassName: manual
  hostPath:
    path: /tmp/restic-nfs-test
    type: DirectoryOrCreate
---
apiVersion: v1
kind: PersistentVolumeClaim
metadata:
  name: global-nfs-pvc
  namespace: default
spec:
  accessModes:
    - ReadWriteMany
  storageClassName: manual
  resources:
    requests:
      storage: 5Gi
  volumeName: local-nfs-pv
```

Apply the simulated NFS resources:
```bash
kubectl apply -f local-nfs-simulation.yaml
```

---

## 3. Deploy Test Application & Mock Volumes

Create a mock application that writes data to a volume provisioned by the CSI driver. This simulates active cluster application traffic.

```yaml
# mock-app.yaml
apiVersion: v1
kind: PersistentVolumeClaim
metadata:
  name: mock-app-pvc
  namespace: default
  labels:
    backup.restic.io/enabled: "true"
  annotations:
    backup.restic.io/snapshot-class: "csi-hostpath-snapclass"
spec:
  accessModes:
    - ReadWriteOnce
  storageClassName: csi-hostpath-sc
  resources:
    requests:
      storage: 1Gi
---
apiVersion: v1
kind: Pod
metadata:
  name: mock-app
  namespace: default
spec:
  containers:
    - name: writer
      image: alpine:latest
      command: ["/bin/sh", "-c"]
      args:
        - |
          echo "Writing test files..."
          mkdir -p /data/logs /data/configs
          while true; do
            echo "$(date): Active workload log line" >> /data/logs/app.log
            echo "config-version: $(date +%s)" > /data/configs/settings.conf
            sleep 10
          done
      volumeMounts:
        - name: app-volume
          mountPath: /data
  volumes:
    - name: app-volume
      persistentVolumeClaim:
        claimName: mock-app-pvc
```

Apply the test application:
```bash
kubectl apply -f mock-app.yaml
```
Verify the pod is running and writing data:
```bash
kubectl exec mock-app -- cat /data/configs/settings.conf
```

---

## 4. Build & Inject Orchestrator Image

### Step 1: Create Backup password Secret
Create a local password secret for restic repositories:
```bash
kubectl create secret generic restic-repo-passwords \
  --namespace=default \
  --from-literal=default-password="minikube-local-test-secret"
```

### Step 2: Build the Container Image
Build the orchestrator image using your Docker utility:
```bash
docker build -t homelab/backup-orchestrator:local .
```

### Step 3: Load the Image into Minikube
Load the locally built image directly into the Minikube registry so it's accessible without pushing to a remote registry:
```bash
minikube image load homelab/backup-orchestrator:local
```

---

## 5. End-to-End Test Scenarios

### Test Scenario 1: Happy Path E2E Backup

We will generate the Kubernetes YAML manifests using the Jsonnet template and execute the backup orchestrator.

1. Generate YAML manifests using `jsonnet` CLI:
   ```bash
   jsonnet -S jsonnet/main.jsonnet > deploy.yaml
   ```
2. Modify the deploy configuration to use your locally loaded image `homelab/backup-orchestrator:local`.
3. Apply the CronJob and permissions:
   ```bash
   kubectl apply -f deploy.yaml
   ```
4. Trigger the backup orchestrator manually by spinning up a Job directly from the CronJob configuration:
   ```bash
   kubectl create job --from=cronjob/backup-orchestrator manual-test-run-1
   ```
5. **Verify Lifecycle Behavior**:
   - Check orchestrator logs:
     ```bash
     kubectl logs -l job-name=manual-test-run-1 -c backup-orchestrator
     ```
   - Watch the provisioning step:
     ```bash
     kubectl get volumesnapshots,pvc,jobs -w
     ```
   - Verify that:
     1. A `VolumeSnapshot` named `backup-snap-mock-app-pvc-<timestamp>` is created and becomes ready.
     2. A temporary PVC named `backup-clone-mock-app-pvc-<timestamp>` binds.
     3. A backup Job named `backup-job-mock-app-pvc-<timestamp>` runs to completion.
     4. Ephemeral resources are cleaned up.
     5. The mock PVC `mock-app-pvc` contains the run marker annotations:
        ```bash
        kubectl get pvc mock-app-pvc -o yaml
        # Look for annotations:
        # backup.restic.io/last-backup-run: "manual-test-run-1"
        # backup.restic.io/last-backup-status: "Succeeded"
        ```

---

### Test Scenario 2: Signal Termination & Resumption

This test case verifies that if the orchestrator container is killed mid-run, active restic backup Jobs are preserved in Kubernetes.

1. Remove the run marker annotation from your mock PVC:
   ```bash
   kubectl annotate pvc mock-app-pvc backup.restic.io/last-backup-run-
   ```
2. Trigger a new manual orchestrator job:
   ```bash
   kubectl create job --from=cronjob/backup-orchestrator manual-test-run-2
   ```
3. Watch the orchestrator logs until the Restic Backup Job is successfully spawned:
   ```bash
   kubectl get pods -w
   # Wait until the pod 'backup-job-mock-app-pvc-xxx' transitions to 'Running'
   ```
4. Terminate the orchestrator pod immediately:
   ```bash
   kubectl delete pod -l job-name=manual-test-run-2 --grace-period=0
   ```
5. **Verify Detachment**:
   - Monitor the active backup pod: `kubectl get pods | grep backup-job`
   - Confirm that the `backup-job` pod **continues running** to completion independently, verifying that signal termination does not disrupt active cluster backups.

---

### Test Scenario 3: State Reconstruction and Log Re-attachment

Verify that restarting the orchestrator allows it to re-attach to the still-running backup Job from Scenario 2.

1. Since we deleted the orchestrator Pod in Scenario 2, the parent Job Controller will automatically spin up a new orchestrator Pod (as long as `backoffLimit` is not exceeded). If you configured `restartPolicy: Never` and the manual Job is marked as failed, clean up the orchestrator Job and run:
   ```bash
   kubectl create job --from=cronjob/backup-orchestrator manual-test-run-3
   ```
   *(Note: Ensure you pass the same environment `JOB_NAME=manual-test-run-2` or run under the same Job name).*
2. Read the new orchestrator logs:
   ```bash
   kubectl logs -l job-name=manual-test-run-3 -c backup-orchestrator
   ```
3. **Verify State Resumption**:
   - The logs should read: `PVC mock-app-pvc is in state: JobActive`.
   - The logs should show the orchestrator **re-attaching to the existing running pod**, streaming the restic logs to stdout, and performing the cleanup operations when the job completes.

---

### Test Scenario 4: Offline Job Completion

Verify that the orchestrator handles jobs that finish while it is completely offline.

1. Remove the annotations from the source PVC:
   ```bash
   kubectl annotate pvc mock-app-pvc backup.restic.io/last-backup-run-
   ```
2. Spin up a new orchestrator Job, let it create the snapshot/clone and start the backup job, then delete the orchestrator Job immediately.
3. Wait 2 minutes for the Restic backup job to finish entirely (confirm with `kubectl get jobs`).
4. Start a new orchestrator Job (named the same as the previous runs or passing the matching job context).
5. **Verify Behavior**:
   - The orchestrator logs should show: `PVC mock-app-pvc is in state: JobCompleted`.
   - The orchestrator should immediately log: `Job backup-job-mock-app-pvc-xxxx was already completed. Success: true`.
   - The orchestrator should execute the cleanup phase (delete clone PVC, delete VolumeSnapshot) and stamp the completion annotations on `mock-app-pvc`.

---

### Test Scenario 5: Skip Redundant Executions

Verify that running the orchestrator twice in the same CronJob invocation doesn't perform redundant work.

1. Trigger a new manual run:
   ```bash
   kubectl create job --from=cronjob/backup-orchestrator manual-test-run-5
   ```
2. Wait for it to complete successfully. Confirm that `mock-app-pvc` contains the annotation `backup.restic.io/last-backup-run: manual-test-run-5`.
3. Force the job container to restart, or trigger a duplicate execution utilizing the same `JOB_NAME` environment variable:
   ```bash
   # Re-run or mimic rerun in the pod
   ```
4. Read the logs:
   - Confirm the orchestrator outputs: `Skipping PVC mock-app-pvc: already successfully backed up in run manual-test-run-5`.
   - Confirm no snapshots, clones, or backup jobs are created.

---

### Test Scenario 6: Concurrency Semaphore Enforcement

Verify that the orchestrator limits concurrent execution of backup pipelines.

1. Create two more mock PVCs: `mock-app-2-pvc` and `mock-app-3-pvc` labeled for backup.
2. Edit the deployed CronJob args to set `--max-concurrent-jobs=1`.
3. Delete all previous run-tracking annotations on the PVCs:
   ```bash
   kubectl annotate pvc --all backup.restic.io/last-backup-run-
   ```
4. Trigger a manual run:
   ```bash
   kubectl create job --from=cronjob/backup-orchestrator manual-test-run-6
   ```
5. Watch the running pods:
   ```bash
   kubectl get pods -w
   ```
6. **Verify Queue Limit**:
   - Verify that **only one** `backup-job-xxx` pod runs at any single moment.
   - Once the first backup job completes and cleans up, the second one should start, followed sequentially by the third, demonstrating queue management.

---

### Test Scenario 7: Data Integrity & Restore Verification

Verify that the data written to the backup can be successfully restored.

1. Verify backups are present in the simulated NFS folder inside the Minikube node:
   ```bash
   minikube ssh -- "ls -la /tmp/restic-nfs-test/repos/"
   # You should see: repos/default-mock-app-pvc/
   ```
2. Deploy a mock restore job:

   ```yaml
   # local-restore-test.yaml
   apiVersion: v1
   kind: PersistentVolumeClaim
   metadata:
     name: mock-app-restore-pvc
     namespace: default
   spec:
     accessModes:
       - ReadWriteOnce
     storageClassName: csi-hostpath-sc
     resources:
       requests:
         storage: 1Gi
   ---
   apiVersion: batch/v1
   kind: Job
   metadata:
     name: restore-job-test
     namespace: default
   spec:
     template:
       spec:
         restartPolicy: Never
         volumes:
           - name: restore-volume
             persistentVolumeClaim:
               claimName: mock-app-restore-pvc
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
                 value: "/mnt/restic-nfs/repos/default-mock-app-pvc"
               - name: RESTIC_PASSWORD
                 value: "minikube-local-test-secret"
             command: ["/bin/sh", "-c"]
             args:
               - |
                 echo "Restoring latest data..."
                 restic restore latest --target /
                 sync
                 echo "Restore finished!"
   ```

3. Apply the restore job:
   ```bash
   kubectl apply -f local-restore-test.yaml
   ```
4. Verify the restore completed successfully:
   ```bash
   kubectl logs job/restore-job-test
   ```
5. Deploy a validation pod to check the restored filesystem:
   ```bash
   kubectl run validator --image=alpine:latest --restart=Never \
     --overrides='{"spec":{"volumes":[{"name":"restored","persistentVolumeClaim":{"claimName":"mock-app-restore-pvc"}}]}}' \
     --exec -- ls -la /target
   ```
   Compare the files (`app.log` and `settings.conf`) in `/target` with `/data` on your original `mock-app` pod. Verify that file checksums match.
