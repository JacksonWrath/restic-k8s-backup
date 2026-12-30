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

local envName(key) = std.asciiUpper(std.strReplace(key, '-', '_'));
local policyArg(key) = '--' + key + '=$(' + envName(key) + ')';
local policyEnv(configMap, keys) = [
  {
    name: envName(key),
    valueFrom: { configMapKeyRef: { name: configMap, key: key, optional: false } },
  }
  for key in keys
];

local exporterResources(namespace, image, stableLabels, policy, policyName, monitor) =
  local name = 'backup-metrics-exporter';
  local labels = stableLabels + { 'app.kubernetes.io/component': name };
  local metadata = { name: name, namespace: namespace, labels: labels };
  local scoped = policy.namespace != '';
  local roleMetadata = { name: name, labels: labels } +
                       (if scoped then { namespace: policy.namespace } else {});
  local roleKind = if scoped then 'Role' else 'ClusterRole';
  local policyKeys = std.objectFields(policy);
  local port = 8080;
  {
    backupPolicy: k.core.v1.configMap.new(policyName, policy) {
      metadata+: { namespace: namespace, labels: stableLabels },
      immutable: true,
    },
    exporterServiceAccount: kube.ServiceAccount(name, namespace) { metadata+: { labels: labels } },
    exporterRole: {
      apiVersion: 'rbac.authorization.k8s.io/v1',
      kind: roleKind,
      metadata: roleMetadata,
      rules: [{ apiGroups: [''], resources: ['persistentvolumeclaims'], verbs: ['list'] }],
    },
    exporterRoleBinding: {
      apiVersion: 'rbac.authorization.k8s.io/v1',
      kind: roleKind + 'Binding',
      metadata: roleMetadata,
      roleRef: { apiGroup: 'rbac.authorization.k8s.io', kind: roleKind, name: name },
      subjects: [{ kind: 'ServiceAccount', name: name, namespace: namespace }],
    },
    exporterDeployment: {
      apiVersion: 'apps/v1',
      kind: 'Deployment',
      metadata: metadata,
      spec: {
        replicas: 1,
        selector: { matchLabels: labels },
        template: {
          metadata: { labels: labels },
          spec: {
            serviceAccountName: name,
            containers: [{
              name: name,
              image: image,
              command: ['/usr/local/bin/backup-metrics-exporter'],
              env: policyEnv(policyName, policyKeys),
              args: std.map(policyArg, policyKeys),
              ports: [{ name: 'metrics', containerPort: port }],
              readinessProbe: { httpGet: { port: 'metrics', path: '/metrics' } },
            }],
          },
        },
      },
    },
    exporterService: k.core.v1.service.new(name, labels, [
      { name: 'metrics', port: port, targetPort: 'metrics' },
    ]) {
      metadata: metadata,
      spec+: { type: 'ClusterIP' },
    },
    [if monitor.enabled then 'serviceMonitor']: {
      apiVersion: 'monitoring.coreos.com/v1',
      kind: 'ServiceMonitor',
      metadata: metadata { labels: monitor.labels + labels },
      spec: {
        selector: { matchLabels: labels },
        endpoints: [{
          port: 'metrics',
          path: '/metrics',
          interval: requiredString('metrics.serviceMonitor.interval', monitor.interval),
        }],
      },
    },
  };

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
  timeZone: '',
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
  metrics: {
    enabled: false,
    image: '',
    scanInterval: '1m',
    completionGrace: null,
    controllerTimeZone: 'UTC',
    serviceMonitor: { enabled: false, labels: {}, interval: '30s' },
  },
};

{
  defaults: defaults,
  backupOrchestrator(config={}):
    local c = defaults + config;
    local metrics = defaults.metrics + c.metrics;
    local monitor = defaults.metrics.serviceMonitor + metrics.serviceMonitor;
    local controllerNamespace = requiredString('namespace', c.namespace);
    local orchestratorImage = requiredString('image', c.image);
    local clusterName = requiredString('clusterName', c.clusterName);
    local timeZone = trimString(c.timeZone);
    local cleanup = c.cleanupManagedResources;
    local restoreOnly = c.restoreOnly;
    local monitoring = metrics.enabled && !cleanup && !restoreOnly;
    local exporterImage = requiredString('metrics.image', metrics.image);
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
    local policy = {
      'cluster-name': clusterName,
      namespace: trimString(c.targetNamespace),
      'backup-interval': requiredString('backupInterval', c.backupInterval),
      'verification-interval': requiredString('verificationInterval', c.verificationInterval),
      'prune-interval': requiredString('pruneInterval', c.pruneInterval),
      'worker-active-deadline': requiredString('workerActiveDeadline', c.workerActiveDeadline),
      schedule: requiredString('schedule', c.schedule),
      // Leave the CronJob in the controller's zone unless explicitly configured.
      'time-zone': if timeZone != '' then timeZone else requiredString('metrics.controllerTimeZone', metrics.controllerTimeZone),
      'scan-interval': requiredString('metrics.scanInterval', metrics.scanInterval),
      'completion-grace':
        if metrics.completionGrace == null then self['worker-active-deadline']
        else requiredString('metrics.completionGrace', metrics.completionGrace),
    };
    // Both Pod templates pin the same immutable policy, including during rollback.
    local policyName = 'backup-policy-' + std.md5(std.manifestJson(policy));
    local sharedKeys = ['cluster-name', 'backup-interval', 'verification-interval', 'prune-interval', 'worker-active-deadline'];
    local sharedArgs =
      if monitoring then std.map(policyArg, sharedKeys)
      else ['--' + key + '=' + policy[key] for key in sharedKeys];
    local scopeArgs = if monitoring then [policyArg('namespace')] else optionalFlag('namespace', c.targetNamespace);
    local name = 'backup-orchestrator';
    local modeArgs =
      if cleanup then ['--cleanup-managed-resources']
      else if restoreOnly then ['--restore-only']
      else if monitoring then ['--record-backup-problems']
      else [];
    local runtimeArgs =
      if cleanup then [
        '--cluster-name=' + clusterName,
      ] + scopeArgs + modeArgs
      else [
        '--restic-secret-namespace=' + controllerNamespace,
        '--nfs-server=' + nfsServer,
        '--nfs-path=' + nfsPath,
        '--nfs-csi-driver=' + nfsCsiDriver,
        '--restic-secret-name=' + resticSecretName,
        '--restic-secret-key=' + resticSecretKey,
        '--restic-image=' + orchestratorImage,
      ] + sharedArgs + [
        '--max-workers=' + std.toString(c.maxWorkers),
        '--default-keep-daily=' + std.toString(c.defaultKeepDaily),
        '--default-keep-weekly=' + std.toString(c.defaultKeepWeekly),
      ] + optionalFlag('nfs-subpath', c.nfsSubpath) + scopeArgs + optionalFlag('default-snapshot-class', snapshotClass) + modeArgs;

    if std.type(cleanup) != 'boolean' || std.type(restoreOnly) != 'boolean' then
      error 'cleanupManagedResources and restoreOnly must be booleans'
    else if cleanup && restoreOnly then
      error 'cleanupManagedResources and restoreOnly cannot both be true'
    else if std.type(metrics.enabled) != 'boolean' || std.type(monitor.enabled) != 'boolean' then
      error 'metrics.enabled and metrics.serviceMonitor.enabled must be booleans'
    else if monitor.enabled && !metrics.enabled then
      error 'metrics.serviceMonitor.enabled requires metrics.enabled'
    else if monitoring && exporterImage == orchestratorImage then
      error 'metrics.image must identify the separate exporter image'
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
          verbs: ['get', 'list', 'create', 'patch', 'delete'],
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
        schedule: policy.schedule,
        [if timeZone != '' then 'timeZone']: timeZone,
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
                    ] + (if monitoring then policyEnv(policyName, sharedKeys + ['namespace']) else []),
                    args: runtimeArgs,
                  },
                ],
              },
            },
          },
        },
      }) + { metadata+: { labels: stableLabels } },
    } + (if monitoring then exporterResources(controllerNamespace, exporterImage, stableLabels, policy, policyName, monitor) else {}),
}
