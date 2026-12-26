local backup = import '../../backup.libsonnet';
local config = import 'config.libsonnet';

backup.backupOrchestrator(config)
