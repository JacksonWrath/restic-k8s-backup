local backup = import '../../backup.libsonnet';
local imageTag = std.extVar('imageTag');

backup.backupOrchestrator({
  namespace: 'default',
  targetNamespace: '',
  // This in-profile test endpoint is supplied only by the E2E infrastructure fixture.
  // Production renders retain their configured NFS endpoint and CSI driver.
  nfsServer: 'e2e-nfs-server.e2e-infra.svc.cluster.local',
  nfsPath: '/',
  nfsCsiDriver: 'nfs.csi.k8s.io',
  snapshotClass: 'csi-hostpath-snapclass',
  resticSecretName: 'restic-repo-passwords',
  resticSecretKey: 'default-password',
  image: 'homelab/backup-orchestrator:' + imageTag,
  clusterName: 'minikube',
  backupInterval: '24h',
  verificationInterval: '0s',
  pruneInterval: '168h',
  workerActiveDeadline: '2h',
  // D4 exercises one finite invocation with three due PVCs across two slots.
  maxWorkers: 2,
  defaultKeepDaily: 7,
  defaultKeepWeekly: 4,
})
