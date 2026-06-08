local backup = import 'backup.libsonnet';

local resources = backup.backupOrchestrator();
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
