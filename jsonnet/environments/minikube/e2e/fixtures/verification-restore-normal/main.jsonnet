local backup = import '../../../../../backup.libsonnet';
local imageTag = std.extVar('imageTag');

backup.backupOrchestrator({
  namespace: 'default',
  targetNamespace: '',
  nfsServer: 'e2e-nfs-server.e2e-infra.svc.cluster.local',
  nfsPath: '/',
  nfsCsiDriver: 'nfs.csi.k8s.io',
  snapshotClass: 'csi-hostpath-snapclass',
  resticSecretName: 'restic-repo-passwords',
  resticSecretKey: 'default-password',
  image: 'homelab/backup-orchestrator:' + imageTag,
  clusterName: 'minikube',
  backupInterval: '24h',
  // Any positive interval makes verification due on the first backup
  // because the new PVC has no verification milestone.
  verificationInterval: '1ns',
  pruneInterval: '168h',
  workerActiveDeadline: '2h',
  maxWorkers: 1,
  defaultKeepDaily: 7,
  defaultKeepWeekly: 4,
})
