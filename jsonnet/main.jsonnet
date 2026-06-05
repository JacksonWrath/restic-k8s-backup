local backup = import 'backup.jsonnet';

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
