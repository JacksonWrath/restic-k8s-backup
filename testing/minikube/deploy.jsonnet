local backup = import '../../jsonnet/backup.jsonnet';
local imageTag = std.extVar('imageTag');

local resources = backup.backupOrchestrator(
  namespace='default',
  targetNamespace='default',
  nfsPvcName='global-nfs-pvc',
  snapshotClass='csi-hostpath-snapclass',
  resticSecretName='restic-repo-passwords',
  resticSecretKey='default-password',
  image='homelab/backup-orchestrator:' + imageTag,
  resticImage='restic/restic:latest',
  clusterName='minikube',
);

{
  apiVersion: 'v1',
  kind: 'List',
  items: [
    resources.serviceAccount,
    resources.clusterRole,
    resources.clusterRoleBinding,
    resources.cronJob,
  ],
}
