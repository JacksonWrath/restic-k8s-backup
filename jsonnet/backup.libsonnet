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

// Default configuration settings for the finite backup orchestrator. The Cron
// schedule is only a polling cadence; the per-PVC backup interval determines
// whether a worker is started.
local defaults = {
  namespace: 'backup-system',
  targetNamespace: '',
  nfsServer: '',
  nfsPath: '',
  nfsSubpath: '',
  nfsCsiDriver: 'nfs.csi.k8s.io',
  snapshotClass: 'rook-ceph-block',
  resticSecretName: 'restic-repository-password',
  resticSecretKey: 'password',
  schedule: '0 2 * * *',
  backupInterval: '24h',
  verificationInterval: '0s',
  pruneInterval: '168h',
  workerActiveDeadline: '2h',
  maxWorkers: 1,
  defaultKeepDaily: 7,
  defaultKeepWeekly: 4,
  // This is the sole image for the orchestrator and all combined workers.
  // Runtime validation permits only a digest, semantic-version tag, or the
  // explicit homelab/backup-orchestrator:local minikube exception.
  image: '',
  clusterName: 'kubernetes',
  restoreOnly: false,
  cleanupManagedResources: false,
};

{
  defaults: defaults,
  backupOrchestrator(config={}):
    local c = defaults + config;
    local controllerNamespace = requiredString('namespace', c.namespace);
    local orchestratorImage = requiredString('image', c.image);
    local clusterName = requiredString('clusterName', c.clusterName);
    local schedule = requiredString('schedule', c.schedule);
    local cleanup = c.cleanupManagedResources;
    local restoreOnly = c.restoreOnly;
    local stableLabels = {
      'backup.restic.io/managed-by': 'restic-k8s-backup',
      'backup.restic.io/instance': clusterName,
    };
    local nfsServer = if cleanup then '' else requiredString('nfsServer', c.nfsServer);
    local nfsPath = if cleanup then '' else requiredString('nfsPath', c.nfsPath);
    local nfsCsiDriver = if cleanup then '' else requiredString('nfsCsiDriver', c.nfsCsiDriver);
    local snapshotClass = if cleanup || restoreOnly then '' else requiredString('snapshotClass', c.snapshotClass);
    local resticSecretName = if cleanup then '' else requiredString('resticSecretName', c.resticSecretName);
    local resticSecretKey = if cleanup then '' else requiredString('resticSecretKey', c.resticSecretKey);
    local backupInterval = if cleanup then '' else requiredString('backupInterval', c.backupInterval);
    local verificationInterval = if cleanup then '' else requiredString('verificationInterval', c.verificationInterval);
    local pruneInterval = if cleanup then '' else requiredString('pruneInterval', c.pruneInterval);
    local workerActiveDeadline = if cleanup then '' else requiredString('workerActiveDeadline', c.workerActiveDeadline);
    local name = 'backup-orchestrator';
    local modeArgs =
      if cleanup then ['--cleanup-managed-resources']
      else if restoreOnly then ['--restore-only']
      else [];
    local runtimeArgs =
      if cleanup then [
        '--cluster-name=' + clusterName,
      ] + optionalFlag('namespace', c.targetNamespace) + modeArgs
      else [
        '--restic-secret-namespace=' + controllerNamespace,
        '--nfs-server=' + nfsServer,
        '--nfs-path=' + nfsPath,
        '--nfs-csi-driver=' + nfsCsiDriver,
        '--restic-secret-name=' + resticSecretName,
        '--restic-secret-key=' + resticSecretKey,
        '--restic-image=' + orchestratorImage,
        '--cluster-name=' + clusterName,
        '--backup-interval=' + backupInterval,
        '--verification-interval=' + verificationInterval,
        '--prune-interval=' + pruneInterval,
        '--worker-active-deadline=' + workerActiveDeadline,
        '--max-workers=' + std.toString(c.maxWorkers),
        '--default-keep-daily=' + std.toString(c.defaultKeepDaily),
        '--default-keep-weekly=' + std.toString(c.defaultKeepWeekly),
      ] + optionalFlag('nfs-subpath', c.nfsSubpath) + optionalFlag('namespace', c.targetNamespace) + optionalFlag('default-snapshot-class', snapshotClass) + modeArgs;

    if std.type(cleanup) != 'boolean' || std.type(restoreOnly) != 'boolean' then
      error 'cleanupManagedResources and restoreOnly must be booleans'
    else if cleanup && restoreOnly then
      error 'cleanupManagedResources and restoreOnly cannot both be true'
    else {
      serviceAccount: kube.ServiceAccount(name, controllerNamespace),

      clusterRole: kube.ClusterRole(name + '-role', [
        {
          apiGroups: [''],
          resources: ['persistentvolumeclaims'],
          verbs: ['get', 'list', 'create', 'patch', 'delete'],
        },
        {
          apiGroups: [''],
          resources: ['persistentvolumes'],
          verbs: ['get', 'list', 'create', 'delete'],
        },
        {
          apiGroups: [''],
          resources: ['namespaces'],
          verbs: ['list'],
        },
        {
          apiGroups: [''],
          resources: ['secrets'],
          verbs: ['get', 'list', 'create', 'update', 'delete'],
        },
        {
          apiGroups: [''],
          resources: ['pods'],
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
        schedule: schedule,
        concurrencyPolicy: 'Forbid',
        successfulJobsHistoryLimit: 1,
        failedJobsHistoryLimit: 1,
        jobTemplate: {
          spec: {
            backoffLimit: 0,
            template: {
              metadata: { labels: stableLabels },
              spec: {
                serviceAccountName: name,
                restartPolicy: 'Never',
                containers: [
                  {
                    name: name,
                    image: orchestratorImage,
                    env: [
                      {
                        name: 'POD_NAMESPACE',
                        valueFrom: {
                          fieldRef: {
                            fieldPath: 'metadata.namespace',
                          },
                        },
                      },
                    ],
                    args: runtimeArgs,
                  },
                ],
              },
            },
          },
        },
      }) + { metadata+: { labels: stableLabels } },
    },
  }
