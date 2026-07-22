package restic

import (
	_ "embed"

	"github.com/daleajackson/restic-k8s-backup/internal/pipeline"
)

//go:embed scripts/backup.sh
var backupScript string

//go:embed scripts/verify.sh
var verificationScript string

//go:embed scripts/restore.sh
var restoreScript string

func Script(stage pipeline.Stage) string {
	switch stage {
	case pipeline.StageBackup:
		return backupScript
	case pipeline.StageVerification:
		return verificationScript
	case pipeline.StageRestore:
		return restoreScript
	default:
		return ""
	}
}
