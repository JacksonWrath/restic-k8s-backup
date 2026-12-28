local backup = import '../../../../../backup.libsonnet';
local imageTag = std.extVar('imageTag');

// Cleanup selects resources by their management labels and needs no NFS
// connection or worker credentials.
backup.backupOrchestrator({
  namespace: 'default',
  targetNamespace: 'e2e-cleanup-isolation',
  image: 'homelab/backup-orchestrator:' + imageTag,
  clusterName: 'minikube',
  cleanupManagedResources: true,
})
