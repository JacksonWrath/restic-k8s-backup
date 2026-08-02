local k = import 'k.libsonnet';

local kube = {
  ServiceAccount(name, ns): k.core.v1.serviceAccount.new(name) + k.core.v1.serviceAccount.mixin.metadata.withNamespace(ns),
  ClusterRole(name, rules): k.rbac.v1.clusterRole.new(name) + k.rbac.v1.clusterRole.withRules(rules),
  ClusterRoleBinding(name, roleRef, subjects): k.rbac.v1.clusterRoleBinding.new(name) + k.rbac.v1.clusterRoleBinding.withSubjects(subjects) {
    roleRef: roleRef,
  },
  CronJob(name, ns, spec): k.batch.v1.cronJob.new(name, spec.schedule) + k.batch.v1.cronJob.mixin.metadata.withNamespace(ns) {
    spec+: spec,
  },
};

local whitespace = ' \t\r\n';
local trimString(value) =
  if std.type(value) != 'string' then
    error 'expected string value, got ' + std.type(value)
  else
    std.stripChars(value, whitespace);

local requiredString(name, value) =
  local trimmed = trimString(value);
  if trimmed == '' then
    error 'backupOrchestrator config "' + name + '" must not be empty'
  else
    trimmed;

local optionalFlag(name, value) =
  local trimmed = trimString(value);
  if trimmed == '' then [] else ['--' + name + '=' + trimmed];


// Default configuration settings for the backup orchestrator deployment.
// Callers can override these fields by passing a custom config object to backupOrchestrator().
local defaults = {
  // The Kubernetes namespace where the backup orchestrator controller resources
  // (CronJob, ServiceAccount, ClusterRole, ClusterRoleBinding) will be deployed.
  namespace: 'backup-system',

  // The Kubernetes namespace containing the PersistentVolumeClaims (PVCs) annotated
  // with "backup.restic.io/enabled=true" that the orchestrator will scan and back up.
  // Leave empty to scan every namespace the ServiceAccount can access.
  targetNamespace: '',

  // Hostname or IP address of the external NFS server storing restic repository directories.
  nfsServer: '',

  // Export path on the external NFS server.
  nfsPath: '',

  // Optional subpath within the NFS export path.
  nfsSubpath: '',

  // CSI driver name for static NFS PersistentVolumes.
  nfsCsiDriver: 'nfs.csi.k8s.io',

  // The default VolumeSnapshotClass used to provision VolumeSnapshots of the source
  // PVCs. This can be overridden per PVC using the "backup.restic.io/snapshot-class" annotation.
  snapshotClass: 'rook-ceph-block',

  // The name of the Kubernetes Secret (stored alongside the orchestrator controller)
  // containing the encryption password for the restic repository.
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
  resticImage: 'restic/restic:0.18.1',

  // The cluster/host identifier tagged on restic snapshots to distinguish backup origins.
  clusterName: 'kubernetes',

  // Stable repository backup-domain identity. Empty defaults to clusterName in
  // the Go configuration loader when clusterName is a valid DNS-1123 label.
  repositoryScope: '',

  // Skip regular backups and only process restore triggers or auto-restores.
  restoreOnly: false,
};

{
  defaults: defaults,
  backupOrchestrator(config={}): {
    local c = defaults + config,
    local controllerNamespace = requiredString('namespace', c.namespace),
    local nfsServer = requiredString('nfsServer', c.nfsServer),
    local nfsPath = requiredString('nfsPath', c.nfsPath),
    local nfsCsiDriver = requiredString('nfsCsiDriver', c.nfsCsiDriver),
    local snapshotClass = requiredString('snapshotClass', c.snapshotClass),
    local resticSecretName = requiredString('resticSecretName', c.resticSecretName),
    local resticSecretKey = requiredString('resticSecretKey', c.resticSecretKey),
    local orchestratorImage = requiredString('image', c.image),
    local resticImage = requiredString('resticImage', c.resticImage),
    local clusterName = requiredString('clusterName', c.clusterName),
    local repositoryScope =
      if trimString(c.repositoryScope) == '' then clusterName
      else requiredString('repositoryScope', c.repositoryScope),

    local name = 'backup-orchestrator',

    serviceAccount: kube.ServiceAccount(name, controllerNamespace),

    clusterRole: kube.ClusterRole(name + '-role', [
      {
        apiGroups: [''],
        resources: ['persistentvolumeclaims'],
        verbs: ['get', 'list', 'create', 'patch', 'update', 'delete'],
      },
      {
        apiGroups: [''],
        resources: ['persistentvolumes'],
        verbs: ['get', 'list', 'create', 'update', 'delete'],
      },
      {
        apiGroups: [''],
        resources: ['namespaces'],
        verbs: ['get', 'list'],
      },
      {
        apiGroups: [''],
        resources: ['secrets'],
        verbs: ['get', 'create', 'update', 'delete'],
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
      [{ kind: 'ServiceAccount', name: name, namespace: controllerNamespace }]
    ),

    cronJob: kube.CronJob(name, controllerNamespace, {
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
                  image: orchestratorImage,
                  env: [
                    {
                      name: 'JOB_NAME',
                      valueFrom: {
                        fieldRef: {
                          fieldPath: "metadata.labels['job-name']",
                        },
                      },
                    },
                    {
                      name: 'POD_NAMESPACE',
                      valueFrom: {
                        fieldRef: {
                          fieldPath: 'metadata.namespace',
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
                  args:
                    [
                      '--restic-secret-namespace=' + controllerNamespace,
                      '--nfs-server=' + nfsServer,
                      '--nfs-path=' + nfsPath,
                      '--nfs-csi-driver=' + nfsCsiDriver,
                      '--default-snapshot-class=' + snapshotClass,
                      '--restic-secret-name=' + resticSecretName,
                      '--restic-secret-key=' + resticSecretKey,
                      '--restic-image=' + resticImage,
                      '--cluster-name=' + clusterName,
                      '--repository-scope=' + repositoryScope,
                      '--max-concurrent-jobs=' + std.toString(c.maxConcurrentJobs),
                    ] + optionalFlag('nfs-subpath', c.nfsSubpath) + optionalFlag('namespace', c.targetNamespace) + (
                      if c.restoreOnly then ['--restore-only'] else []
                    ),
                },
              ],
            },
          },
        },
      },
    }),
  },
}
