package orchestrator

import (
	"context"
	"errors"
	"fmt"

	"github.com/daleajackson/restic-k8s-backup/internal/config"
)

func (o *Orchestrator) runPVC(ctx context.Context, p pvcWork) error {
	prior, err := o.resumePreviousWork(ctx, p)
	if err != nil {
		return errors.Join(prior.backupErr, err)
	}

	switch o.config.Mode {
	case config.ModeNormal:
		return errors.Join(prior.backupErr, o.backupIfDue(ctx, p, prior.inspection))
	case config.ModeRestoreOnly:
		if prior.backupErr != nil {
			return prior.backupErr
		}
		return o.restorePVC(ctx, p, prior.inspection, prior.restore)
	default:
		return fmt.Errorf("unexpected mode %q", o.config.Mode)
	}
}
