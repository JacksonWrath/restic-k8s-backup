local backup = import '../../../../../backup.libsonnet';
local imageTag = std.extVar('imageTag');

// E4 drives the documented explicit cleanup CLI mode, scoped to its own
// namespace.  It deliberately has no NFS or worker configuration surface.
backup.backupOrchestrator({
  namespace: 'default',
  targetNamespace: 'e2e-cleanup-isolation',
  image: 'homelab/backup-orchestrator:' + imageTag,
  clusterName: 'minikube',
  cleanupManagedResources: true,
})
