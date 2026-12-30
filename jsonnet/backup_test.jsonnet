local backup = import 'backup.libsonnet';

local common = {
  namespace: 'backup-system',
  targetNamespace: 'apps',
  nfsServer: 'nfs.example.test',
  nfsPath: '/exports/restic',
  nfsSubpath: 'homelab',
  nfsCsiDriver: 'nfs.csi.k8s.io',
  snapshotClass: 'csi-snapshots',
  resticSecretName: 'source-restic-password',
  resticSecretKey: 'password',
  image: 'example.test/restic-k8s-backup:v1.2.3',
  clusterName: 'home',
  backupInterval: '24h',
  verificationInterval: '0s',
  pruneInterval: '168h',
  workerActiveDeadline: '2h',
  maxWorkers: 2,
  defaultKeepDaily: 7,
  defaultKeepWeekly: 4,
};

local normal = backup.backupOrchestrator(common);
local verification = backup.backupOrchestrator(common + { verificationInterval: '168h' });
local restore = backup.backupOrchestrator(common + { restoreOnly: true });
// Cleanup intentionally needs no historical NFS or Secret configuration.
local cleanup = backup.backupOrchestrator({
  namespace: 'backup-system',
  targetNamespace: 'apps',
  image: 'example.test/restic-k8s-backup:v1.2.3',
  clusterName: 'home',
  cleanupManagedResources: true,
});
local exporterImage = 'example.test/restic-k8s-backup-metrics-exporter:v1.2.3';
local enabled = { metrics: { enabled: true, image: exporterImage } };
local monitorEnabled = enabled { metrics+: { serviceMonitor: { enabled: true } } };
local scoped = backup.backupOrchestrator(common + enabled);
local allNamespaces = backup.backupOrchestrator(common + {
  targetNamespace: ' ',
  workerActiveDeadline: '3h',
  metrics: { enabled: true, image: exporterImage, controllerTimeZone: 'Europe/Paris' },
});
local monitored = backup.backupOrchestrator(common + {
  schedule: '  0 4 * * * ',
  timeZone: 'Asia/Tokyo',
  verificationInterval: ' 72h ',
  metrics: {
    enabled: true,
    image: exporterImage,
    scanInterval: '15s',
    completionGrace: '6h',
    serviceMonitor: { enabled: true, interval: '45s', labels: { team: 'storage' } },
  },
});

local container(rendered) = rendered.cronJob.spec.jobTemplate.spec.template.spec.containers[0];
local args(rendered) = container(rendered).args;
local has(rendered, flag) = std.member(args(rendered), flag);
local lacks(rendered, flag) = !has(rendered, flag);
local stableLabels = {
  'backup.restic.io/managed-by': 'restic-k8s-backup',
  'backup.restic.io/instance': 'home',
};
local rule(resources) = std.filter(function(item) item.resources == resources, normal.clusterRole.rules)[0];

local exporterLabels = stableLabels + { 'app.kubernetes.io/component': 'backup-metrics-exporter' };
local sharedKeys = ['backup-interval', 'cluster-name', 'namespace', 'prune-interval', 'verification-interval', 'worker-active-deadline'];
local checkReferences(c, policy, keys) =
  std.all([
    local env = std.asciiUpper(std.strReplace(key, '-', '_'));
    local flag = '--' + key + '=';
    std.filter(function(arg) std.startsWith(arg, flag), c.args) == [flag + '$(' + env + ')'] &&
    std.filter(function(entry) entry.name == env, c.env) == [{
      name: env,
      valueFrom: { configMapKeyRef: { name: policy.metadata.name, key: key, optional: false } },
    }]
    for key in keys
  ]);

local checkExporter(r, namespace='') =
  local sa = r.exporterServiceAccount.metadata;
  local role = r.exporterRole;
  local binding = r.exporterRoleBinding;
  local deployment = r.exporterDeployment;
  local pod = deployment.spec.template.spec;
  local exporter = pod.containers[0];
  local service = r.exporterService;
  local policy = r.backupPolicy;
  local policyKeys = std.objectFields(policy.data);
  assert policy.kind == 'ConfigMap' && policy.immutable && policy.metadata.namespace == common.namespace;
  assert policy.data.namespace == namespace && policy.data.schedule == r.cronJob.spec.schedule;
  assert std.length(r.cronJob.spec.jobTemplate.spec.template.spec.containers) == 1;
  assert r.cronJob.spec.jobTemplate.spec.template.metadata.labels == stableLabels;
  assert has(r, '--record-backup-problems') && has(r, '--max-workers=2') && has(r, '--default-keep-daily=7');
  assert checkReferences(container(r), policy, sharedKeys) && std.length(container(r).env) == std.length(sharedKeys) + 1;
  assert checkReferences(exporter, policy, policyKeys);
  assert std.length(exporter.args) == std.length(policyKeys) && std.length(exporter.env) == std.length(policyKeys);
  assert !std.objectHas(pod, 'volumes') && !std.objectHas(exporter, 'volumeMounts') && !std.objectHas(exporter, 'envFrom');
  assert exporter.command == ['/usr/local/bin/backup-metrics-exporter'];
  assert exporter.image == exporterImage && exporter.image != container(r).image;
  assert container(r).image == common.image && has(r, '--restic-image=' + common.image);
  assert sa.name != r.serviceAccount.metadata.name && sa.namespace == common.namespace && pod.serviceAccountName == sa.name;
  assert role.kind == (if namespace == '' then 'ClusterRole' else 'Role');
  assert role.rules == [{ apiGroups: [''], resources: ['persistentvolumeclaims'], verbs: ['list'] }];
  assert binding.kind == role.kind + 'Binding';
  assert binding.roleRef == { apiGroup: 'rbac.authorization.k8s.io', kind: role.kind, name: role.metadata.name };
  assert binding.subjects == [{ kind: 'ServiceAccount', name: sa.name, namespace: sa.namespace }];
  assert std.all([
    if namespace == '' then !std.objectHas(resource.metadata, 'namespace')
    else resource.metadata.namespace == namespace
    for resource in [role, binding]
  ]);
  assert deployment.metadata.namespace == common.namespace && service.metadata.namespace == common.namespace;
  assert deployment.kind == 'Deployment' && deployment.spec.replicas == 1 && std.length(pod.containers) == 1;
  assert deployment.spec.selector.matchLabels == exporterLabels && deployment.spec.template.metadata.labels == exporterLabels;
  assert service.spec.selector == exporterLabels && service.metadata.labels == exporterLabels;
  assert service.spec.type == 'ClusterIP' && service.spec.ports == [{ name: 'metrics', port: 8080, targetPort: 'metrics' }];
  assert exporter.ports == [{ name: 'metrics', containerPort: 8080 }];
  true;

assert std.objectFields(normal) == ['clusterRole', 'clusterRoleBinding', 'cronJob', 'serviceAccount'];
assert lacks(normal, '--record-backup-problems');
assert backup.backupOrchestrator(common + monitorEnabled + { restoreOnly: true }) == restore;
assert backup.backupOrchestrator(common + monitorEnabled + { cleanupManagedResources: true }) == cleanup;
local repinned = backup.backupOrchestrator(common + enabled { metrics+: { image: 'example.test/metrics@sha256:' + std.repeat('a', 64) } });
assert repinned.exporterDeployment.spec.template.spec.containers[0].image != exporterImage;
assert repinned.cronJob == scoped.cronJob && repinned.backupPolicy == scoped.backupPolicy;
assert backup.backupOrchestrator(common + { restoreOnly: true, metrics: { enabled: true } }) == restore;
assert backup.backupOrchestrator(common + { cleanupManagedResources: true, metrics: { enabled: true } }) == cleanup;
assert checkExporter(scoped, 'apps') && !std.objectHas(scoped, 'serviceMonitor');
assert scoped.backupPolicy.data == {
  'cluster-name': 'home',
  namespace: 'apps',
  'backup-interval': '24h',
  'verification-interval': '0s',
  'prune-interval': '168h',
  'worker-active-deadline': '2h',
  schedule: '0 2 * * *',
  'time-zone': 'UTC',
  'scan-interval': '1m',
  'completion-grace': '2h',
};
assert checkExporter(allNamespaces);
assert !std.objectHas(allNamespaces.cronJob.spec, 'timeZone');
assert allNamespaces.backupPolicy.data['time-zone'] == 'Europe/Paris';
assert allNamespaces.backupPolicy.data['completion-grace'] == '3h';
assert checkExporter(monitored, 'apps');
assert monitored.cronJob.spec.timeZone == 'Asia/Tokyo';
assert monitored.backupPolicy.data == scoped.backupPolicy.data {
  schedule: '0 4 * * *',
  'time-zone': 'Asia/Tokyo',
  'verification-interval': '72h',
  'scan-interval': '15s',
  'completion-grace': '6h',
};
assert backup.backupOrchestrator(common + monitorEnabled).serviceMonitor.spec.endpoints[0].interval == '30s';
assert monitored.serviceMonitor.apiVersion == 'monitoring.coreos.com/v1' && monitored.serviceMonitor.kind == 'ServiceMonitor';
assert monitored.serviceMonitor.metadata.namespace == common.namespace;
assert monitored.serviceMonitor.metadata.labels == exporterLabels + { team: 'storage' };
assert monitored.serviceMonitor.spec.selector.matchLabels == exporterLabels;
assert monitored.serviceMonitor.spec.endpoints == [{ port: 'metrics', path: '/metrics', interval: '45s' }];
assert backup.backupOrchestrator(common + enabled + { maxWorkers: 5 }).backupPolicy == scoped.backupPolicy;
assert backup.backupOrchestrator(common + enabled + { backupInterval: '48h' }).backupPolicy.metadata.name != scoped.backupPolicy.metadata.name;
assert monitored.backupPolicy.metadata.name != scoped.backupPolicy.metadata.name;

assert normal.cronJob.metadata.labels == stableLabels;
assert normal.cronJob.spec.jobTemplate.spec.template.metadata.labels == stableLabels;
assert normal.cronJob.spec.concurrencyPolicy == 'Forbid';
assert normal.cronJob.spec.jobTemplate.spec.backoffLimit == 0;
assert normal.cronJob.spec.jobTemplate.spec.template.spec.restartPolicy == 'Never';
assert normal.cronJob.spec.successfulJobsHistoryLimit == 1;
assert normal.cronJob.spec.failedJobsHistoryLimit == 1;
assert !std.objectHas(normal.cronJob.spec.jobTemplate.spec, 'ttlSecondsAfterFinished');
assert container(normal).image == 'example.test/restic-k8s-backup:v1.2.3';
assert has(normal, '--restic-image=example.test/restic-k8s-backup:v1.2.3');
assert has(normal, '--backup-interval=24h');
assert has(normal, '--verification-interval=0s');
assert has(normal, '--prune-interval=168h');
assert has(normal, '--worker-active-deadline=2h');
assert has(normal, '--max-workers=2');
assert has(normal, '--default-keep-daily=7');
assert has(normal, '--default-keep-weekly=4');
assert has(normal, '--default-snapshot-class=csi-snapshots');
assert has(normal, '--nfs-server=nfs.example.test');
assert has(normal, '--restic-secret-name=source-restic-password');
assert lacks(normal, '--restore-only');
assert lacks(normal, '--cleanup-managed-resources');
assert std.length(container(normal).env) == 1;
assert container(normal).env[0].name == 'POD_NAMESPACE';
assert has(verification, '--verification-interval=168h');
assert has(restore, '--restore-only');
assert has(restore, '--restic-image=example.test/restic-k8s-backup:v1.2.3');
assert has(restore, '--nfs-server=nfs.example.test');
assert lacks(restore, '--default-snapshot-class=csi-snapshots');
assert args(cleanup) == ['--cluster-name=home', '--namespace=apps', '--cleanup-managed-resources'];
assert rule(['persistentvolumeclaims']).verbs == ['get', 'list', 'create', 'patch', 'delete'];
assert rule(['persistentvolumes']).verbs == ['get', 'list', 'create', 'patch', 'delete'];
assert rule(['namespaces']).verbs == ['list'];
assert rule(['pods']).verbs == ['get', 'list', 'delete'];
assert std.length(std.filter(function(item) item.resources == ['pods/log'], normal.clusterRole.rules)) == 0;
{
  normalArgs: args(normal),
  verificationArgs: args(verification),
  restoreArgs: args(restore),
  cleanupArgs: args(cleanup),
}
