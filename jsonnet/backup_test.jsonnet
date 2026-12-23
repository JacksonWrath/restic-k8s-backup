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

local container(rendered) = rendered.cronJob.spec.jobTemplate.spec.template.spec.containers[0];
local args(rendered) = container(rendered).args;
local has(rendered, flag) = std.member(args(rendered), flag);
local lacks(rendered, flag) = !has(rendered, flag);
local stableLabels = {
  'backup.restic.io/managed-by': 'restic-k8s-backup',
  'backup.restic.io/instance': 'home',
};
local rule(resources) = std.filter(function(item) item.resources == resources, normal.clusterRole.rules)[0];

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
assert rule(['persistentvolumes']).verbs == ['get', 'list', 'create', 'delete'];
assert rule(['namespaces']).verbs == ['list'];
assert rule(['pods']).verbs == ['get', 'list', 'delete'];
assert std.length(std.filter(function(item) item.resources == ['pods/log'], normal.clusterRole.rules)) == 0;
{
  normalArgs: args(normal),
  verificationArgs: args(verification),
  restoreArgs: args(restore),
  cleanupArgs: args(cleanup),
}
