local backup = import '../../../../../backup.libsonnet';
local config = import '../../../config.libsonnet';

backup.backupOrchestrator(config + {
  metrics: {
    enabled: true,
    image: 'homelab/backup-metrics-exporter:' + std.extVar('imageTag'),
    scanInterval: '2s',
  },
})
