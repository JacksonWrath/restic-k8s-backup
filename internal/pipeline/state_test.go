package pipeline

import (
	"strings"
	"testing"
)

func TestReconstructBackupPhases(t *testing.T) {
	t.Parallel()

	snapshot := observed(ResourceSnapshot, StageSnapshot, "snapshot")
	clone := observed(ResourcePVC, StageClone, "clone")
	clone.SnapshotName = snapshot.Name
	clone.ClonePVCName = clone.Name
	backup := observed(ResourceJob, StageBackup, "backup")
	backup.SnapshotName = snapshot.Name
	backup.ClonePVCName = clone.Name
	verificationPVC := observed(ResourcePVC, StageVerificationVolume, "verification-pvc")
	verificationPVC.SnapshotName = snapshot.Name
	verificationPVC.ClonePVCName = clone.Name
	verificationPVC.RestorePVCName = verificationPVC.Name
	verificationPVC.ResticSnapshotID = "restic-snapshot-id"
	verificationJob := observed(ResourceJob, StageVerification, "verification")
	verificationJob.SnapshotName = snapshot.Name
	verificationJob.ClonePVCName = clone.Name
	verificationJob.RestorePVCName = verificationPVC.Name
	verificationJob.ResticSnapshotID = verificationPVC.ResticSnapshotID

	tests := []struct {
		name      string
		resources []ObservedResource
		phase     Phase
		outcome   Outcome
		active    bool
	}{
		{name: "snapshot", resources: []ObservedResource{snapshot}, phase: PhaseSnapshotReady, outcome: OutcomeUnknown},
		{name: "clone", resources: []ObservedResource{snapshot, clone}, phase: PhaseCloneReady, outcome: OutcomeUnknown},
		{name: "backup active", resources: []ObservedResource{snapshot, clone, backup}, phase: PhaseBackupJobActive, outcome: OutcomeUnknown, active: true},
		{name: "backup completed", resources: []ObservedResource{snapshot, clone, completed(backup, true)}, phase: PhaseBackupJobCompleted, outcome: OutcomeSucceeded},
		{name: "verification volume", resources: []ObservedResource{snapshot, clone, completed(backup, true), verificationPVC}, phase: PhaseVerificationVolumeReady, outcome: OutcomeUnknown},
		{name: "verification active", resources: []ObservedResource{snapshot, clone, completed(backup, true), verificationPVC, verificationJob}, phase: PhaseVerificationJobActive, outcome: OutcomeUnknown, active: true},
		{name: "verification completed", resources: []ObservedResource{snapshot, clone, completed(backup, true), verificationPVC, completed(verificationJob, true)}, phase: PhaseVerificationJobCompleted, outcome: OutcomeSucceeded},
	}

	for _, test := range tests {
		test := test
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()
			state := Reconstruct("data", false, test.resources)
			if state.Phase() != test.phase || state.Outcome() != test.outcome {
				t.Fatalf("Reconstruct() = phase %q outcome %q, want phase %q outcome %q; reasons: %v", state.Phase(), state.Outcome(), test.phase, test.outcome, state.Reasons())
			}
			if state.ActiveRunner() != test.active {
				t.Fatalf("ActiveRunner() = %t, want %t for phase %q", state.ActiveRunner(), test.active, state.Phase())
			}
		})
	}
}

func TestReconstructRestoreJob(t *testing.T) {
	t.Parallel()

	job := observed(ResourceJob, StageRestore, "restore")
	job.Operation = OperationRestore
	job.SnapshotName = "snapshot-id"
	active := Reconstruct("data", false, []ObservedResource{job})
	if active.Phase() != PhaseRestoreJobActive || !active.ActiveRunner() {
		t.Fatalf("active restore = phase %q active %t, want active restore runner; reasons: %v", active.Phase(), active.ActiveRunner(), active.Reasons())
	}

	state := Reconstruct("data", false, []ObservedResource{completed(job, false)})

	if state.Phase() != PhaseRestoreJobCompleted || state.Outcome() != OutcomeFailed {
		t.Fatalf("Reconstruct() = phase %q outcome %q, want completed failed; reasons: %v", state.Phase(), state.Outcome(), state.Reasons())
	}
	if state.RestoreJobName() != job.Name || state.RestoreSelector() != job.SnapshotName {
		t.Fatalf("restore relationships not preserved: job=%q selector=%q", state.RestoreJobName(), state.RestoreSelector())
	}
}

func TestReconstructBootstrapProbeJob(t *testing.T) {
	t.Parallel()

	job := observed(ResourceJob, StageBootstrapProbe, "bootstrap-probe")
	job.Operation = OperationBootstrapProbe
	job.RestorePVCName = "data"
	active := Reconstruct("data", false, []ObservedResource{job})
	if active.Phase() != PhaseBootstrapProbeActive || !active.ActiveRunner() {
		t.Fatalf("active probe = phase %q active %t, want active probe runner; reasons: %v", active.Phase(), active.ActiveRunner(), active.Reasons())
	}
	if active.BootstrapProbeJobName() != job.Name {
		t.Fatalf("probe Job name = %q, want %q", active.BootstrapProbeJobName(), job.Name)
	}

	completedState := Reconstruct("data", false, []ObservedResource{completed(job, true)})
	if completedState.Phase() != PhaseBootstrapProbeCompleted || completedState.Outcome() != OutcomeSucceeded {
		t.Fatalf("completed probe = phase %q outcome %q, want completed success; reasons: %v", completedState.Phase(), completedState.Outcome(), completedState.Reasons())
	}
}

func TestReconstructBootstrapProbeRejectsDifferentTargetPVC(t *testing.T) {
	t.Parallel()

	job := observed(ResourceJob, StageBootstrapProbe, "bootstrap-probe")
	job.Operation = OperationBootstrapProbe
	job.RestorePVCName = "other-data"
	state := Reconstruct("data", false, []ObservedResource{job})
	if state.Phase() != PhaseNeedsAttention {
		t.Fatalf("probe with mismatched target phase = %q, want needs attention", state.Phase())
	}
	if reasons := strings.Join(state.Reasons(), " "); !strings.Contains(reasons, "other-data") || !strings.Contains(reasons, "data") {
		t.Fatalf("probe target mismatch is not actionable: %q", reasons)
	}
}

func TestReconstructRejectsMultiplePipelinesWithoutNewestSelection(t *testing.T) {
	t.Parallel()

	first := observed(ResourceSnapshot, StageSnapshot, "first")
	second := observed(ResourceSnapshot, StageSnapshot, "second")
	second.PipelineID = "pipeline-2"
	state := Reconstruct("data", false, []ObservedResource{first, second})

	if state.Phase() != PhaseNeedsAttention || state.Outcome() != OutcomeNeedsAttention {
		t.Fatalf("Reconstruct() phase = %q, outcome = %q, want needs attention", state.Phase(), state.Outcome())
	}
	reasons := strings.Join(state.Reasons(), " ")
	if !strings.Contains(reasons, "pipeline-1") || !strings.Contains(reasons, "pipeline-2") {
		t.Fatalf("conflict does not identify both pipelines: %q", reasons)
	}
}

func TestReconstructRejectsBrokenRelationships(t *testing.T) {
	t.Parallel()

	snapshot := observed(ResourceSnapshot, StageSnapshot, "snapshot")
	clone := observed(ResourcePVC, StageClone, "clone")
	clone.SnapshotName = "different-snapshot"
	clone.ClonePVCName = clone.Name
	state := Reconstruct("data", false, []ObservedResource{snapshot, clone})

	if state.Phase() != PhaseNeedsAttention {
		t.Fatalf("Reconstruct() phase = %q, want needs attention", state.Phase())
	}
	if reasons := strings.Join(state.Reasons(), " "); !strings.Contains(reasons, "different-snapshot") {
		t.Fatalf("relationship conflict is not actionable: %q", reasons)
	}
}

func TestReconstructRejectsVerificationOfDifferentResticSnapshot(t *testing.T) {
	t.Parallel()

	snapshot := observed(ResourceSnapshot, StageSnapshot, "snapshot")
	clone := observed(ResourcePVC, StageClone, "clone")
	clone.SnapshotName = snapshot.Name
	clone.ClonePVCName = clone.Name
	backup := completed(observed(ResourceJob, StageBackup, "backup"), true)
	backup.SnapshotName = snapshot.Name
	backup.ClonePVCName = clone.Name
	verificationPVC := observed(ResourcePVC, StageVerificationVolume, "verification-pvc")
	verificationPVC.SnapshotName = snapshot.Name
	verificationPVC.ClonePVCName = clone.Name
	verificationPVC.RestorePVCName = verificationPVC.Name
	verificationPVC.ResticSnapshotID = "snapshot-a"
	verificationJob := observed(ResourceJob, StageVerification, "verification-job")
	verificationJob.SnapshotName = snapshot.Name
	verificationJob.ClonePVCName = clone.Name
	verificationJob.RestorePVCName = verificationPVC.Name
	verificationJob.ResticSnapshotID = "snapshot-b"

	state := Reconstruct("data", false, []ObservedResource{snapshot, clone, backup, verificationPVC, verificationJob})
	if state.Phase() != PhaseNeedsAttention {
		t.Fatalf("Reconstruct() phase = %q, want needs attention", state.Phase())
	}
	if reasons := strings.Join(state.Reasons(), " "); !strings.Contains(reasons, "snapshot-a") || !strings.Contains(reasons, "snapshot-b") {
		t.Fatalf("Restic snapshot conflict is not actionable: %q", reasons)
	}
}

func TestReconstructAppliesLegacyMigrationBoundary(t *testing.T) {
	t.Parallel()

	legacy := observed(ResourceJob, StageBackup, "legacy-backup")
	legacy.PipelineID = ""
	legacy.Operation = ""
	state := Reconstruct("data", false, []ObservedResource{legacy})

	if state.Phase() != PhaseNeedsAttention {
		t.Fatalf("Reconstruct() phase = %q, want needs attention", state.Phase())
	}
	if reasons := strings.Join(state.Reasons(), " "); !strings.Contains(reasons, "no pipeline ID") || !strings.Contains(reasons, "managed-resource cleanup") {
		t.Fatalf("legacy migration boundary is not actionable: %q", reasons)
	}
}

func TestReconstructFinalizedBackupIsCleanupOnlyAcrossPartialCleanup(t *testing.T) {
	t.Parallel()

	snapshot := observed(ResourceSnapshot, StageSnapshot, "snapshot")
	clone := observed(ResourcePVC, StageClone, "clone")
	clone.SnapshotName = snapshot.Name
	clone.ClonePVCName = clone.Name
	backup := completed(observed(ResourceJob, StageBackup, "backup"), true)
	backup.SnapshotName = snapshot.Name
	backup.ClonePVCName = clone.Name
	verificationPVC := observed(ResourcePVC, StageVerificationVolume, "verification-pvc")
	verificationPVC.SnapshotName = snapshot.Name
	verificationPVC.ClonePVCName = clone.Name
	verificationPVC.RestorePVCName = verificationPVC.Name
	verificationPVC.ResticSnapshotID = "restic-snapshot-id"
	verificationJob := completed(observed(ResourceJob, StageVerification, "verification"), true)
	verificationJob.SnapshotName = snapshot.Name
	verificationJob.ClonePVCName = clone.Name
	verificationJob.RestorePVCName = verificationPVC.Name
	verificationJob.ResticSnapshotID = verificationPVC.ResticSnapshotID

	full := []ObservedResource{snapshot, clone, backup, verificationPVC, verificationJob}
	finalization := &FinalizationRecord{
		PipelineID: "pipeline-1", Operation: OperationBackup,
		Status: FinalizationSucceeded, ResticSnapshotID: verificationPVC.ResticSnapshotID,
	}
	for _, remaining := range [][]ObservedResource{
		full,
		{snapshot, clone, backup, verificationPVC},
		{snapshot, clone, verificationPVC},
		{snapshot, clone},
		{snapshot},
		{clone},
		{verificationJob},
	} {
		state := ReconstructWithFinalization("data", false, remaining, finalization)
		if state.Phase() != PhaseCleanupOnly || state.FinalizationStatus() != FinalizationSucceeded {
			t.Fatalf("remaining stages %v reconstructed as phase %q status %q, want cleanup-only success; reasons: %v", stages(remaining), state.Phase(), state.FinalizationStatus(), state.Reasons())
		}
		if _, err := state.WithBackupJob("new-runner"); err == nil {
			t.Fatalf("cleanup-only state for remaining stages %v allowed a runner transition", stages(remaining))
		}
	}

	state := ReconstructWithFinalization("data", false, nil, finalization)
	if state.Phase() != PhaseReady {
		t.Fatalf("fully cleaned finalized pipeline phase = %q, want ready", state.Phase())
	}
}

func TestReconstructFinalizedVerificationFailurePreservesCompleteEvidence(t *testing.T) {
	t.Parallel()

	snapshot := observed(ResourceSnapshot, StageSnapshot, "snapshot")
	clone := observed(ResourcePVC, StageClone, "clone")
	clone.SnapshotName, clone.ClonePVCName = snapshot.Name, clone.Name
	backup := completed(observed(ResourceJob, StageBackup, "backup"), true)
	backup.SnapshotName, backup.ClonePVCName = snapshot.Name, clone.Name
	verificationPVC := observed(ResourcePVC, StageVerificationVolume, "verification-pvc")
	verificationPVC.SnapshotName, verificationPVC.ClonePVCName = snapshot.Name, clone.Name
	verificationPVC.RestorePVCName, verificationPVC.ResticSnapshotID = verificationPVC.Name, "restic-snapshot-id"
	verificationJob := completed(observed(ResourceJob, StageVerification, "verification"), false)
	verificationJob.SnapshotName, verificationJob.ClonePVCName = snapshot.Name, clone.Name
	verificationJob.RestorePVCName, verificationJob.ResticSnapshotID = verificationPVC.Name, verificationPVC.ResticSnapshotID
	finalization := &FinalizationRecord{
		PipelineID: "pipeline-1", Operation: OperationBackup, Status: FinalizationVerificationFailed,
	}

	state := ReconstructWithFinalization("data", false, []ObservedResource{snapshot, clone, backup, verificationPVC, verificationJob}, finalization)
	if state.Phase() != PhaseCleanupOnly || !state.PreserveEvidence() {
		t.Fatalf("failed verification = phase %q preserve=%t, want cleanup-only preserved evidence; reasons: %v", state.Phase(), state.PreserveEvidence(), state.Reasons())
	}

	state = ReconstructWithFinalization("data", false, []ObservedResource{snapshot, clone, backup, verificationPVC}, finalization)
	if state.Phase() != PhaseNeedsAttention || !strings.Contains(strings.Join(state.Reasons(), " "), "complete failed verification evidence") {
		t.Fatalf("partial failed-verification evidence = phase %q reasons %v, want needs attention", state.Phase(), state.Reasons())
	}
}

func TestReconstructFinalizationMustMatchCurrentPipelineAndResult(t *testing.T) {
	t.Parallel()

	job := completed(observed(ResourceJob, StageRestore, "restore"), true)
	job.Operation = OperationRestore
	job.SnapshotName = "latest"

	historical := &FinalizationRecord{
		PipelineID: "older-pipeline", Operation: OperationRestore,
		Status: FinalizationSucceeded, ResticSnapshotID: "resolved-id",
	}
	state := ReconstructWithFinalization("data", false, []ObservedResource{job}, historical)
	if state.Phase() != PhaseRestoreJobCompleted {
		t.Fatalf("historical record authorized cleanup or blocked adoption: phase %q reasons %v", state.Phase(), state.Reasons())
	}

	verificationPVC := observed(ResourcePVC, StageVerificationVolume, "verification-pvc")
	verificationPVC.SnapshotName = "snapshot"
	verificationPVC.ClonePVCName = "clone"
	verificationPVC.RestorePVCName = verificationPVC.Name
	verificationPVC.ResticSnapshotID = "actual-id"
	finalization := &FinalizationRecord{
		PipelineID: "pipeline-1", Operation: OperationBackup,
		Status: FinalizationSucceeded, ResticSnapshotID: "different-id",
	}
	state = ReconstructWithFinalization("data", false, []ObservedResource{verificationPVC}, finalization)
	if state.Phase() != PhaseNeedsAttention || !strings.Contains(strings.Join(state.Reasons(), " "), "different-id") {
		t.Fatalf("mismatched durable result = phase %q reasons %v, want needs attention", state.Phase(), state.Reasons())
	}
}

func TestReconstructRejectsIncompleteMatchingFinalization(t *testing.T) {
	t.Parallel()

	snapshot := observed(ResourceSnapshot, StageSnapshot, "snapshot")
	state := ReconstructWithFinalization("data", false, []ObservedResource{snapshot}, &FinalizationRecord{
		PipelineID: "pipeline-1", Operation: OperationBackup,
		ValidationIssues: []string{"missing backup.restic.io/last-attempt-status"},
	})
	if state.Phase() != PhaseNeedsAttention || !strings.Contains(strings.Join(state.Reasons(), " "), "incomplete or contradictory") {
		t.Fatalf("incomplete durable record = phase %q reasons %v, want needs attention", state.Phase(), state.Reasons())
	}
}

func TestReconstructTerminatingResourceRequiresMatchingFinalization(t *testing.T) {
	t.Parallel()

	snapshot := observed(ResourceSnapshot, StageSnapshot, "snapshot")
	snapshot.Deleting = true
	state := ReconstructWithFinalization("data", false, []ObservedResource{snapshot}, nil)
	if state.Phase() != PhaseNeedsAttention || !strings.Contains(strings.Join(state.Reasons(), " "), "terminating") {
		t.Fatalf("unfinalized terminating resource = phase %q reasons %v, want needs attention", state.Phase(), state.Reasons())
	}

	state = ReconstructWithFinalization("data", false, []ObservedResource{snapshot}, &FinalizationRecord{
		PipelineID: "pipeline-1", Operation: OperationBackup,
		Status: FinalizationSucceeded, ResticSnapshotID: "restic-snapshot-id",
	})
	if state.Phase() != PhaseCleanupOnly || state.SnapshotName() != snapshot.Name {
		t.Fatalf("finalized terminating resource = phase %q snapshot %q, want cleanup-only; reasons: %v", state.Phase(), state.SnapshotName(), state.Reasons())
	}
}

func TestReconstructFinalizedRestoreAndProbeAreCleanupOnly(t *testing.T) {
	t.Parallel()

	restore := completed(observed(ResourceJob, StageRestore, "restore"), true)
	restore.Operation = OperationBootstrapRestore
	restore.SnapshotName = "latest"
	state := ReconstructWithFinalization("data", false, []ObservedResource{restore}, &FinalizationRecord{
		PipelineID: "pipeline-1", Operation: OperationBootstrapRestore,
		Status: FinalizationSucceeded, ResticSnapshotID: "resolved-id",
	})
	if state.Phase() != PhaseCleanupOnly || state.RestoreJobName() != restore.Name {
		t.Fatalf("finalized restore = phase %q job %q, want cleanup-only %q; reasons: %v", state.Phase(), state.RestoreJobName(), restore.Name, state.Reasons())
	}

	probe := completed(observed(ResourceJob, StageBootstrapProbe, "probe"), true)
	probe.Operation = OperationBootstrapProbe
	probe.RestorePVCName = "data"
	state = ReconstructWithFinalization("data", false, []ObservedResource{probe}, &FinalizationRecord{
		PipelineID: "pipeline-1", Operation: OperationBootstrapProbe,
		Status: FinalizationRepositoryMissing,
	})
	if state.Phase() != PhaseCleanupOnly || state.BootstrapProbeJobName() != probe.Name || state.Outcome() != OutcomeNoOp {
		t.Fatalf("finalized probe = phase %q job %q outcome %q, want cleanup-only no-op; reasons: %v", state.Phase(), state.BootstrapProbeJobName(), state.Outcome(), state.Reasons())
	}
}

func TestStateRejectsInvalidTransition(t *testing.T) {
	t.Parallel()

	state, err := Ready(Identity{SourcePVC: "data", PipelineID: "pipeline-1", Operation: OperationBackup})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := state.WithVerificationPVC("verification", "restic-snapshot-id"); err == nil {
		t.Fatal("WithVerificationPVC() accepted a verification PVC before a succeeded backup")
	}
}

func observed(kind ResourceKind, stage Stage, name string) ObservedResource {
	resource := ObservedResource{
		Kind: kind, Name: name, SourcePVC: "data", PipelineID: "pipeline-1",
		Operation: OperationBackup, Stage: stage,
	}
	if stage == StageSnapshot {
		resource.SnapshotName = name
	}
	return resource
}

func completed(resource ObservedResource, succeeded bool) ObservedResource {
	resource.JobComplete = true
	resource.JobSucceeded = succeeded
	return resource
}

func stages(resources []ObservedResource) []Stage {
	result := make([]Stage, 0, len(resources))
	for _, resource := range resources {
		result = append(result, resource.Stage)
	}
	return result
}
