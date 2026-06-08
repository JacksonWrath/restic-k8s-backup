local kube = {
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

// Default configuration settings for the backup orchestrator deployment.
// Callers can override these fields by passing a custom config object to backupOrchestrator().
local defaults = {
  // The Kubernetes namespace where the backup orchestrator controller resources
  // (CronJob, ServiceAccount, ClusterRole, ClusterRoleBinding) will be deployed.
  namespace: 'backup-system',

  // The Kubernetes namespace containing the PersistentVolumeClaims (PVCs) annotated
  // with "backup.restic.io/enabled=true" that the orchestrator will scan and back up.
  targetNamespace: 'default',

  // The name of the PersistentVolumeClaim that exposes the shared NFS storage
  // where restic repository directories are stored. Both the backup and verification
  // runner Jobs mount this PVC to write and read backup data.
  nfsPvcName: 'global-nfs-pvc',

  // The default VolumeSnapshotClass used to provision VolumeSnapshots of the source
  // PVCs. This can be overridden per PVC using the "backup.restic.io/snapshot-class" annotation.
  snapshotClass: 'rook-ceph-block',

  // The name of the Kubernetes Secret (stored in targetNamespace) containing the
  // encryption password for the restic repository.
  resticSecretName: 'restic-repository-password',

  // The key inside the restic Secret containing the password bytes.
  resticSecretKey: 'password',

  // The cron schedule expression (e.g. daily at 2:00 AM) that controls when the
  // orchestrator CronJob runs.
  schedule: '0 2 * * *',

  // The maximum number of PVC backup pipelines (snapshot, clone, backup, verification)
  // that the orchestrator processes concurrently.
  maxConcurrentJobs: 3,

  // Optional Go duration string (e.g. "24h"). If set, the orchestrator periodically
  // verifies recovery by restoring the backup and running a diff against the snapshot clone.
  restoreVerificationInterval: '',

  // The restart policy applied to the backup orchestrator controller container (typically "OnFailure" or "Never").
  orchestratorRestartPolicy: 'OnFailure',

  // The backoff limit (max retry count) for the backup orchestrator CronJob before it is considered failed.
  orchestratorBackoffLimit: 6,

  // Additional environment variables to inject into the backup orchestrator controller.
  extraEnv: [],

  // The container image used for the backup orchestrator controller.
  image: 'homelab/backup-orchestrator:latest',

  // The container image used for the restic runner Jobs performing backup, forget/prune, and restore/verification.
  resticImage: 'restic/restic:latest',

  // The cluster/host identifier tagged on restic snapshots to distinguish backup origins.
  clusterName: 'kubernetes',
};

{
  defaults: defaults,
  backupOrchestrator(config={}): {
    local c = defaults + config,

    local name = 'backup-orchestrator',

    serviceAccount: kube.ServiceAccount(name, c.namespace),

    clusterRole: kube.ClusterRole(name + '-role', [
      {
        apiGroups: [''],
        resources: ['persistentvolumeclaims'],
        verbs: ['get', 'list', 'create', 'patch', 'update', 'delete'],
      },
      {
        apiGroups: [''],
        resources: ['secrets'],
        verbs: ['get'],
      },
      {
        apiGroups: [''],
        resources: ['pods', 'pods/log'],
        verbs: ['get', 'list', 'delete'],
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
      [{ kind: 'ServiceAccount', name: name, namespace: c.namespace }]
    ),

    cronJob: kube.CronJob(name, c.namespace, {
      schedule: c.schedule,
      concurrencyPolicy: 'Forbid',
      successfulJobsHistoryLimit: 1,
      failedJobsHistoryLimit: 1,
      jobTemplate: {
        spec: {
          backoffLimit: c.orchestratorBackoffLimit,
          template: {
            metadata: {
              labels: { app: name },
            },
            spec: {
              serviceAccountName: name,
              restartPolicy: c.orchestratorRestartPolicy,
              containers: [
                {
                  name: name,
                  image: c.image,
                  env: [
                    {
                      name: 'JOB_NAME',
                      valueFrom: {
                        fieldRef: {
                          fieldPath: 'metadata.labels[\'job-name\']',
                        },
                      },
                    },
                  ] + (
                    if c.restoreVerificationInterval != '' then [
                      {
                        name: 'RESTORE_VERIFICATION_INTERVAL',
                        value: c.restoreVerificationInterval,
                      },
                    ] else []
                  ) + c.extraEnv,
                  args: [
                    '--namespace=' + c.targetNamespace,
                    '--nfs-pvc-name=' + c.nfsPvcName,
                    '--default-snapshot-class=' + c.snapshotClass,
                    '--restic-secret-name=' + c.resticSecretName,
                    '--restic-secret-key=' + c.resticSecretKey,
                    '--restic-image=' + c.resticImage,
                    '--cluster-name=' + c.clusterName,
                    '--max-concurrent-jobs=' + std.toString(c.maxConcurrentJobs),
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
