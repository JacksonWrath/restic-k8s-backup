local backup = import '../../jsonnet/backup.libsonnet';
local imageTag = std.extVar('imageTag');
local restoreVerificationInterval = std.extVar('restoreVerificationInterval');
local forceVerificationFailure = std.extVar('forceVerificationFailure');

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

local resources = backup.backupOrchestrator({
  namespace: 'default',
  targetNamespace: 'default',
  nfsPvcName: 'global-nfs-pvc',
  snapshotClass: 'csi-hostpath-snapclass',
  resticSecretName: 'restic-repo-passwords',
  resticSecretKey: 'default-password',
  image: 'homelab/backup-orchestrator:' + imageTag,
  resticImage: 'restic/restic:latest',
  clusterName: 'minikube',
  restoreVerificationInterval: restoreVerificationInterval,
  orchestratorRestartPolicy: orchestratorRestartPolicy,
  orchestratorBackoffLimit: orchestratorBackoffLimit,
  extraEnv: extraEnv,
});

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
