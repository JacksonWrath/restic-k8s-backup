local kube = {
  ServiceAccount(name, ns): {
    apiVersion: 'v1',
    kind: 'ServiceAccount',
    metadata: { name: name, namespace: ns },
  },
  ClusterRole(name, rules): {
    apiVersion: 'rbac.authorization.k8s.io/v1',
    kind: 'ClusterRole',
    metadata: { name: name },
    rules: rules,
  },
  ClusterRoleBinding(name, roleRef, subjects): {
    apiVersion: 'rbac.authorization.k8s.io/v1',
    kind: 'ClusterRoleBinding',
    metadata: { name: name },
    roleRef: roleRef,
    subjects: subjects,
  },
  CronJob(name, ns, spec): {
    apiVersion: 'batch/v1',
    kind: 'CronJob',
    metadata: { name: name, namespace: ns },
    spec: spec,
  },
};

{
  backupOrchestrator(
    namespace='backup-system',
    targetNamespace='default',
    nfsPvcName='global-nfs-pvc',
    snapshotClass='rook-ceph-block',
    resticSecretName='restic-repository-password',
    resticSecretKey='password',
    schedule='0 2 * * *',
    maxConcurrentJobs=3,
    restoreVerificationInterval='',
    orchestratorRestartPolicy='OnFailure',
    orchestratorBackoffLimit=6,
    extraEnv=[],
    image='homelab/backup-orchestrator:latest',
    resticImage='restic/restic:latest',
    clusterName='kubernetes'
  ): {
    local name = 'backup-orchestrator',

    serviceAccount: kube.ServiceAccount(name, namespace),

    clusterRole: kube.ClusterRole(name + '-role', [
      {
        apiGroups: [''],
        resources: ['persistentvolumeclaims'],
        verbs: ['get', 'list', 'create', 'patch', 'update', 'delete'],
      },
      {
        apiGroups: [''],
        resources: ['secrets'],
        verbs: ['get'],
      },
      {
        apiGroups: [''],
        resources: ['pods', 'pods/log'],
        verbs: ['get', 'list', 'delete'],
      },
      {
        apiGroups: ['batch'],
        resources: ['jobs'],
        verbs: ['get', 'list', 'create', 'delete'],
      },
      {
        apiGroups: ['snapshot.storage.k8s.io'],
        resources: ['volumesnapshots'],
        verbs: ['get', 'list', 'create', 'delete'],
      },
    ]),

    clusterRoleBinding: kube.ClusterRoleBinding(
      name + '-binding',
      { apiGroup: 'rbac.authorization.k8s.io', kind: 'ClusterRole', name: name + '-role' },
      [{ kind: 'ServiceAccount', name: name, namespace: namespace }]
    ),

    cronJob: kube.CronJob(name, namespace, {
      schedule: schedule,
      concurrencyPolicy: 'Forbid',
      successfulJobsHistoryLimit: 1,
      failedJobsHistoryLimit: 1,
      jobTemplate: {
        spec: {
          backoffLimit: orchestratorBackoffLimit,
          template: {
            metadata: {
              labels: { app: name },
            },
            spec: {
              serviceAccountName: name,
              restartPolicy: orchestratorRestartPolicy,
              containers: [
                {
                  name: name,
                  image: image,
                  env: [
                    {
                      name: 'JOB_NAME',
                      valueFrom: {
                        fieldRef: {
                          fieldPath: 'metadata.labels[\'job-name\']',
                        },
                      },
                    },
                  ] + (
                    if restoreVerificationInterval != '' then [
                      {
                        name: 'RESTORE_VERIFICATION_INTERVAL',
                        value: restoreVerificationInterval,
                      },
                    ] else []
                  ) + extraEnv,
                  args: [
                    '--namespace=' + targetNamespace,
                    '--nfs-pvc-name=' + nfsPvcName,
                    '--default-snapshot-class=' + snapshotClass,
                    '--restic-secret-name=' + resticSecretName,
                    '--restic-secret-key=' + resticSecretKey,
                    '--restic-image=' + resticImage,
                    '--cluster-name=' + clusterName,
                    '--max-concurrent-jobs=' + std.toString(maxConcurrentJobs),
                  ],
                },
              ],
            },
          },
        },
      },
    }),
  },
}
