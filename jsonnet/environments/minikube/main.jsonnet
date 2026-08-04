local backup = import '../../backup.libsonnet';
local imageTag = std.extVar('imageTag');

backup.backupOrchestrator({
  namespace: 'default',
  targetNamespace: '',
  nfsServer: '127.0.0.1',
  nfsPath: '/tmp/restic-nfs-test',
  nfsCsiDriver: 'hostPath',
  snapshotClass: 'csi-hostpath-snapclass',
  resticSecretName: 'restic-repo-passwords',
  resticSecretKey: 'default-password',
  image: 'homelab/backup-orchestrator:' + imageTag,
  clusterName: 'minikube',
  backupInterval: '24h',
  verificationInterval: '0s',
  pruneInterval: '168h',
  workerActiveDeadline: '2h',
  maxWorkers: 1,
  defaultKeepDaily: 7,
  defaultKeepWeekly: 4,
})
