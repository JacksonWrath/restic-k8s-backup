package orchestrator

import (
	"testing"
	"time"

	"github.com/daleajackson/restic-k8s-backup/internal/config"
	"github.com/daleajackson/restic-k8s-backup/internal/run"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

func TestBackupPreflightRejectsMalformedMilestones(t *testing.T) {
	o := &Orchestrator{config: config.Config{DefaultKeepDaily: 7, DefaultKeepWeekly: 4, DefaultSnapshotClass: "snap", PruneInterval: time.Hour}, now: time.Now}
	for _, annotations := range []map[string]string{{run.AnnotationLastBackupRun: "20260804t120000.000000000z-0123456789abcdef"}, {run.AnnotationLastRestoreSnapshot: "bad"}, {run.AnnotationForceBackup: "yes"}, {run.AnnotationRetentionKeepDaily: "1x"}, {run.AnnotationSnapshotClass: "INVALID"}} {
		pvc := &corev1.PersistentVolumeClaim{ObjectMeta: metav1.ObjectMeta{Namespace: "apps", Name: "data", Annotations: annotations}}
		if _, err := o.parseBackupState(pvc); err == nil {
			t.Fatalf("invalid state accepted: %v", annotations)
		}
	}
}
