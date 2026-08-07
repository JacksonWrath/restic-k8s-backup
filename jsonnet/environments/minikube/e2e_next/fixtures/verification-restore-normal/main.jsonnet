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
  // An initial PVC has no verification milestone, so this makes verification
  // due on its first backup without changing the shared E2 render.
  verificationInterval: '1ns',
  pruneInterval: '168h',
  workerActiveDeadline: '2h',
  maxWorkers: 1,
  defaultKeepDaily: 7,
  defaultKeepWeekly: 4,
})
