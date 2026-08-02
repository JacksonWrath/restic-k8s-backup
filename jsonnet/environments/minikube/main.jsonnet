local backup = import '../../backup.libsonnet';
local imageTag = std.extVar('imageTag');
local restoreVerificationInterval = std.extVar('restoreVerificationInterval');
local forceVerificationFailure = std.extVar('forceVerificationFailure');
local restoreOnly = std.extVar('restoreOnly') == 'true';

local extraEnv =
  if forceVerificationFailure == 'true' then [
    {
      name: 'RESTORE_VERIFICATION_TEST_MUTATE_SNAPSHOT',
      value: 'true',
    },
  ] else [];

local orchestratorRestartPolicy =
  if forceVerificationFailure == 'true' then 'Never' else 'OnFailure';

local orchestratorBackoffLimit =
  if forceVerificationFailure == 'true' then 0 else 6;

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
  resticImage: 'homelab/backup-orchestrator:' + imageTag,
  clusterName: 'minikube',
  restoreVerificationInterval: restoreVerificationInterval,
  orchestratorRestartPolicy: orchestratorRestartPolicy,
  orchestratorBackoffLimit: orchestratorBackoffLimit,
  extraEnv: extraEnv,
  restoreOnly: restoreOnly,
})
