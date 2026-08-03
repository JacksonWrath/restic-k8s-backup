package pipeline

import (
	"fmt"
	"sort"
	"strings"
)

// Phase is the next explicit reconciliation point for one pipeline.
type Phase string

const (
	PhaseSkipped                            Phase = "skipped"
	PhaseReady                              Phase = "ready"
	PhaseSnapshotReady                      Phase = "snapshot-ready"
	PhaseCloneReady                         Phase = "clone-ready"
	PhaseBackupJobActive                    Phase = "backup-job-active"
	PhaseBackupJobCompleted                 Phase = "backup-job-completed"
	PhaseVerificationVolumeReady            Phase = "verification-volume-ready"
	PhaseVerificationJobActive              Phase = "verification-job-active"
	PhaseVerificationJobCompleted           Phase = "verification-job-completed"
	PhaseRestoreJobActive                   Phase = "restore-job-active"
	PhaseRestoreJobCompleted                Phase = "restore-job-completed"
	PhaseBootstrapProbeActive               Phase = "bootstrap-probe-active"
	PhaseBootstrapProbeCompleted            Phase = "bootstrap-probe-completed"
	PhaseRepositoryInspectActive            Phase = "repository-inspect-active"
	PhaseRepositoryInspectCompleted         Phase = "repository-inspect-completed"
	PhaseRepositoryInitActive               Phase = "repository-initialize-active"
	PhaseRepositoryInitCompleted            Phase = "repository-initialize-completed"
	PhaseRepositoryCommitActive             Phase = "repository-commit-active"
	PhaseRepositoryCommitCompleted          Phase = "repository-commit-completed"
	PhaseRepositoryRestoreResolveActive     Phase = "repository-restore-resolve-active"
	PhaseRepositoryRestoreResolveCompleted  Phase = "repository-restore-resolve-completed"
	PhaseRepositoryRestoreValidateActive    Phase = "repository-restore-validate-active"
	PhaseRepositoryRestoreValidateCompleted Phase = "repository-restore-validate-completed"
	PhaseRetentionActive                    Phase = "retention-active"
	PhaseRetentionCompleted                 Phase = "retention-completed"
	PhaseCleanupOnly                        Phase = "cleanup-only"
	PhaseNeedsAttention                     Phase = "needs-attention"
)

// FinalizationStatus is the durable result recorded on the source PVC before
// ephemeral pipeline evidence is removed.
type FinalizationStatus string

const (
	FinalizationSucceeded              FinalizationStatus = "Succeeded"
	FinalizationFailed                 FinalizationStatus = "Failed"
	FinalizationVerificationFailed     FinalizationStatus = "VerificationFailed"
	FinalizationBootstrapRequired      FinalizationStatus = "BootstrapRequired"
	FinalizationSafetyLockRejected     FinalizationStatus = "SafetyLockRejected"
	FinalizationRepositoryMissing      FinalizationStatus = "RepositoryMissing"
	FinalizationRepositoryStateMissing FinalizationStatus = "RepositoryStateMissing"
	FinalizationNeedsAttention         FinalizationStatus = "NeedsAttention"
)

// FinalizationRecord is the typed subset of source-PVC annotations used to
// decide whether remaining resources are cleanup-only evidence. Parsing stays
// with the annotation-owning adapter; reconstruction validates the record
// against the resource group before trusting it.
type FinalizationRecord struct {
	PipelineID                              string
	Operation                               Operation
	Status                                  FinalizationStatus
	BackupStatus                            string
	ResticSnapshotID                        string
	RepositoryScope                         string
	CommitID                                string
	AcceptanceMode                          string
	SnapshotIdentityVersion                 string
	VerificationStatus                      string
	VerificationCompletedAt                 string
	LatestSuccessfulVerificationCompletedAt string
	RestoreRequestID                        string
	RestoreSelectionKind                    string
	RestoreRepositoryID                     string
	RestoreHEADGeneration                   string
	RestoreCommitSHA256                     string
	RestoreHEADSnapshotID                   string
	ValidationIssues                        []string
}

type ResourceKind string

const (
	ResourceSnapshot ResourceKind = "VolumeSnapshot"
	ResourcePVC      ResourceKind = "PersistentVolumeClaim"
	ResourceJob      ResourceKind = "Job"
)

// ObservedResource is the metadata needed to reconstruct state. Kubernetes
// object details stay behind the kube facade and command adapter.
type ObservedResource struct {
	Kind                              ResourceKind
	Name                              string
	SourcePVC                         string
	PipelineID                        string
	Operation                         Operation
	Stage                             Stage
	SnapshotName                      string
	ClonePVCName                      string
	RestorePVCName                    string
	ResticSnapshotID                  string
	RestoreRequest                    string
	RepositoryRequest                 string
	RepositoryScope                   string
	RepositoryCommitID                string
	RepositoryVerificationStatus      string
	RepositoryVerificationCompletedAt string
	JobComplete                       bool
	JobSucceeded                      bool
	Deleting                          bool
	ValidationIssues                  []string
}

// Artifacts is a copy of the exact resource and result identities carried by a
// pipeline state. Empty fields mean that the corresponding artifact has not
// been observed or created.
type Artifacts struct {
	Snapshot                         string
	ClonePVC                         string
	BackupJob                        string
	VerificationPVC                  string
	VerificationJob                  string
	RestoreJob                       string
	BootstrapProbeJob                string
	RepositoryJob                    string
	RepositoryInspectJob             string
	RepositoryInitJob                string
	RepositoryCommitJob              string
	RepositoryInspectRequest         string
	RepositoryInitRequest            string
	RepositoryCommitRequest          string
	RepositoryRestoreResolveJob      string
	RepositoryRestoreResolveRequest  string
	RepositoryRestoreValidateJob     string
	RepositoryRestoreValidateRequest string
	RetentionJob                     string
	RetentionRequest                 string
	RestoreSelector                  string
	RestoreRequest                   string
	ResticSnapshotID                 string
}

// State is one concrete, immutable-by-convention view of a validated pipeline.
// Its fields remain private so Kubernetes observations can become authoritative
// only through the reconstruction constructors in this package.
type State struct {
	phase        Phase
	outcome      Outcome
	identity     Identity
	artifacts    Artifacts
	finalization FinalizationStatus
	reasons      []string
}

func Ready(identity Identity) (State, error) {
	if err := validateIdentity(identity); err != nil {
		return State{}, err
	}
	return State{phase: PhaseReady, outcome: OutcomeUnknown, identity: identity}, nil
}

func Skipped(sourcePVC string) State {
	return State{phase: PhaseSkipped, outcome: OutcomeNoOp, identity: Identity{SourcePVC: sourcePVC}}
}

func NeedsAttention(sourcePVC string, reasons ...string) State {
	cleaned := make([]string, 0, len(reasons))
	for _, reason := range reasons {
		if reason = strings.TrimSpace(reason); reason != "" {
			cleaned = append(cleaned, reason)
		}
	}
	sort.Strings(cleaned)
	return State{
		phase: PhaseNeedsAttention, outcome: OutcomeNeedsAttention,
		identity: Identity{SourcePVC: sourcePVC}, reasons: cleaned,
	}
}

func (s State) Phase() Phase { return s.phase }

func (s State) Outcome() Outcome { return s.outcome }

func (s State) Identity() Identity { return s.identity }

func (s State) Artifacts() Artifacts { return s.artifacts }

func (s State) FinalizationStatus() FinalizationStatus { return s.finalization }

func (s State) PreserveEvidence() bool {
	return s.phase == PhaseCleanupOnly && (s.finalization == FinalizationVerificationFailed || s.finalization == FinalizationNeedsAttention || s.finalization == FinalizationRepositoryStateMissing ||
		(IsRestoreOperation(s.identity.Operation) && s.finalization == FinalizationFailed))
}

func (s State) Reasons() []string { return append([]string(nil), s.reasons...) }

func (s State) ActiveRunner() bool {
	return s.phase == PhaseBackupJobActive || s.phase == PhaseVerificationJobActive || s.phase == PhaseRestoreJobActive || s.phase == PhaseBootstrapProbeActive ||
		s.phase == PhaseRepositoryInspectActive || s.phase == PhaseRepositoryInitActive || s.phase == PhaseRepositoryCommitActive || s.phase == PhaseRepositoryRestoreResolveActive || s.phase == PhaseRepositoryRestoreValidateActive || s.phase == PhaseRetentionActive
}

func (s State) RepositoryStage() Stage {
	switch s.phase {
	case PhaseRepositoryInspectActive, PhaseRepositoryInspectCompleted:
		return StageRepositoryInspect
	case PhaseRepositoryInitActive, PhaseRepositoryInitCompleted:
		return StageRepositoryInit
	case PhaseRepositoryCommitActive, PhaseRepositoryCommitCompleted:
		return StageRepositoryCommit
	case PhaseRepositoryRestoreResolveActive, PhaseRepositoryRestoreResolveCompleted:
		return StageRepositoryRestoreResolve
	case PhaseRepositoryRestoreValidateActive, PhaseRepositoryRestoreValidateCompleted:
		return StageRepositoryRestoreValidate
	case PhaseRetentionActive, PhaseRetentionCompleted:
		return StageRetention
	default:
		return ""
	}
}

func (s State) SnapshotCreated(name string) State {
	s.phase = PhaseSnapshotReady
	s.artifacts.Snapshot = name
	return s
}

func (s State) CloneCreated(name string) State {
	s.phase = PhaseCloneReady
	s.artifacts.ClonePVC = name
	return s
}

func (s State) BackupJobCreated(name string) State {
	s.phase = PhaseBackupJobActive
	s.artifacts.BackupJob = name
	return s
}

func (s State) VerificationPVCCreated(name, resticSnapshotID string) State {
	s.phase = PhaseVerificationVolumeReady
	s.outcome = OutcomeUnknown
	s.artifacts.VerificationPVC = name
	s.artifacts.ResticSnapshotID = resticSnapshotID
	return s
}

func (s State) VerificationJobCreated(name string) State {
	s.phase = PhaseVerificationJobActive
	s.artifacts.VerificationJob = name
	return s
}

func (s State) RestoreJobCreated(selector, name string) State {
	s.phase = PhaseRestoreJobActive
	s.artifacts.RestoreSelector = selector
	s.artifacts.RestoreJob = name
	return s
}

func (s State) BootstrapProbeJobCreated(name string) State {
	s.phase = PhaseBootstrapProbeActive
	s.artifacts.BootstrapProbeJob = name
	return s
}

func (s State) RepositoryJobCreated(stage Stage, name, request string) State {
	active, _ := repositoryPhases(stage)
	s.phase = active
	s.outcome = OutcomeUnknown
	s.artifacts.RepositoryJob = name
	s.artifacts.setRepositoryArtifact(stage, name, request)
	return s
}

// RepositoryReadyForData advances only after the orchestrator has read and
// validated terminal inspection/initialization results. It preserves any
// already reconstructed data-path phase.
func (s State) RepositoryReadyForData() State {
	if s.phase != PhaseRepositoryInspectCompleted && s.phase != PhaseRepositoryInitCompleted {
		return s
	}
	s.phase, s.outcome = PhaseReady, OutcomeUnknown
	if s.artifacts.Snapshot != "" {
		s.phase = PhaseSnapshotReady
	}
	if s.artifacts.ClonePVC != "" {
		s.phase = PhaseCloneReady
	}
	if s.artifacts.BackupJob != "" {
		s.phase = PhaseBackupJobActive
	}
	return s
}

func (s State) RunnerCompleted(succeeded bool) State {
	if succeeded {
		s.outcome = OutcomeSucceeded
	} else {
		s.outcome = OutcomeFailed
	}
	switch s.phase {
	case PhaseBackupJobActive:
		s.phase = PhaseBackupJobCompleted
	case PhaseVerificationJobActive:
		s.phase = PhaseVerificationJobCompleted
	case PhaseRestoreJobActive:
		s.phase = PhaseRestoreJobCompleted
	case PhaseBootstrapProbeActive:
		s.phase = PhaseBootstrapProbeCompleted
	case PhaseRepositoryInspectActive:
		s.phase = PhaseRepositoryInspectCompleted
	case PhaseRepositoryInitActive:
		s.phase = PhaseRepositoryInitCompleted
	case PhaseRepositoryCommitActive:
		s.phase = PhaseRepositoryCommitCompleted
	case PhaseRepositoryRestoreResolveActive:
		s.phase = PhaseRepositoryRestoreResolveCompleted
	case PhaseRepositoryRestoreValidateActive:
		s.phase = PhaseRepositoryRestoreValidateCompleted
	case PhaseRetentionActive:
		s.phase = PhaseRetentionCompleted
	}
	return s
}

func validateIdentity(identity Identity) error {
	if identity.SourcePVC == "" || identity.PipelineID == "" {
		return fmt.Errorf("source PVC and pipeline ID are required")
	}
	if identity.Operation != OperationBackup && identity.Operation != OperationBootstrapProbe && identity.Operation != OperationRetentionMaintenance && !IsRestoreOperation(identity.Operation) {
		return fmt.Errorf("unsupported pipeline operation %q", identity.Operation)
	}
	return nil
}

// Reconstruct validates all non-deleting resources observed for one source.
// It never resolves multiple candidates by creation time.
func Reconstruct(sourcePVC string, skip bool, resources []ObservedResource) State {
	return ReconstructWithFinalization(sourcePVC, skip, resources, nil)
}

// ReconstructWithFinalization combines validated resources with the durable
// source-PVC result. A matching finalized pipeline is closed cleanup-only work
// and can never transition back to runner creation.
func ReconstructWithFinalization(sourcePVC string, skip bool, resources []ObservedResource, finalization *FinalizationRecord) State {
	if sourcePVC == "" {
		return NeedsAttention(sourcePVC, "source PVC is required for state reconstruction")
	}
	if len(resources) == 0 {
		if skip {
			return Skipped(sourcePVC)
		}
		return State{phase: PhaseReady, outcome: OutcomeUnknown, identity: Identity{SourcePVC: sourcePVC}}
	}

	reasons := make([]string, 0)
	groups := make(map[string][]ObservedResource)
	for _, resource := range resources {
		for _, issue := range resource.ValidationIssues {
			if issue = strings.TrimSpace(issue); issue != "" {
				reasons = append(reasons, fmt.Sprintf("%s %s is incompatible: %s", resource.Kind, resource.Name, issue))
			}
		}
		if resource.SourcePVC != sourcePVC {
			reasons = append(reasons, fmt.Sprintf("%s %s identifies source PVC %q", resource.Kind, resource.Name, resource.SourcePVC))
		}
		if resource.PipelineID == "" {
			reasons = append(reasons, fmt.Sprintf("legacy %s %s has no pipeline ID; run explicit managed-resource cleanup before upgrading", resource.Kind, resource.Name))
			continue
		}
		groups[resource.PipelineID] = append(groups[resource.PipelineID], resource)
	}
	if len(reasons) > 0 {
		return NeedsAttention(sourcePVC, reasons...)
	}
	if len(groups) != 1 {
		ids := make([]string, 0, len(groups))
		for id := range groups {
			ids = append(ids, id)
		}
		sort.Strings(ids)
		return NeedsAttention(sourcePVC, fmt.Sprintf("multiple active pipeline identities found: %s", strings.Join(ids, ", ")))
	}

	var pipelineID string
	var groupResources []ObservedResource
	for pipelineID, groupResources = range groups {
	}
	if finalization != nil {
		for _, issue := range finalization.ValidationIssues {
			if issue = strings.TrimSpace(issue); issue != "" {
				reasons = append(reasons, "durable finalization record is incomplete or contradictory: "+issue)
			}
		}
		if len(reasons) > 0 {
			return NeedsAttention(sourcePVC, reasons...)
		}
		// A complete record for another pipeline is ordinary history. It must
		// neither authorize cleanup nor prevent reconstruction of newer work.
		if finalization.PipelineID == pipelineID {
			return reconstructFinalizedGroup(sourcePVC, pipelineID, groupResources, *finalization)
		}
	}
	for _, resource := range groupResources {
		if resource.Deleting {
			reasons = append(reasons, fmt.Sprintf("%s %s is terminating without a matching durable finalization record", resource.Kind, resource.Name))
		}
	}
	if len(reasons) > 0 {
		return NeedsAttention(sourcePVC, reasons...)
	}
	return reconstructGroup(sourcePVC, pipelineID, groupResources)
}

func reconstructFinalizedGroup(sourcePVC, pipelineID string, resources []ObservedResource, finalization FinalizationRecord) State {
	identity, byStage, reasons := describeGroup(sourcePVC, pipelineID, resources)
	if finalization.Operation != identity.Operation {
		reasons = append(reasons, fmt.Sprintf("durable operation %q does not match pipeline operation %q", finalization.Operation, identity.Operation))
	}
	if !validFinalizationStatus(identity.Operation, finalization.Status) {
		reasons = append(reasons, fmt.Sprintf("durable status %q is not valid for operation %q", finalization.Status, identity.Operation))
	}

	if identity.Operation == OperationBackup {
		reasons = append(reasons, validateFinalizedBackupSubset(byStage, finalization)...)
	} else if IsRestoreOperation(identity.Operation) {
		reasons = append(reasons, validateFinalizedRestoreSubset(byStage, finalization)...)
	} else if identity.Operation == OperationBootstrapProbe {
		reasons = append(reasons, validateFinalizedProbeSubset(byStage, finalization)...)
	}
	if len(reasons) > 0 {
		return NeedsAttention(sourcePVC, reasons...)
	}

	artifacts := artifactsFromObserved(byStage)
	if artifacts.ResticSnapshotID == "" {
		artifacts.ResticSnapshotID = finalization.ResticSnapshotID
	}
	return State{
		phase: PhaseCleanupOnly, outcome: finalizationOutcome(finalization.Status),
		identity: identity, artifacts: artifacts, finalization: finalization.Status,
	}
}

func describeGroup(sourcePVC, pipelineID string, resources []ObservedResource) (Identity, map[Stage]ObservedResource, []string) {
	reasons := make([]string, 0)
	byStage := make(map[Stage]ObservedResource)
	var operation Operation
	for _, resource := range resources {
		if resource.Operation != OperationBackup && resource.Operation != OperationBootstrapProbe && resource.Operation != OperationRetentionMaintenance && !IsRestoreOperation(resource.Operation) {
			reasons = append(reasons, fmt.Sprintf("%s %s has unsupported operation %q", resource.Kind, resource.Name, resource.Operation))
		} else if operation == "" {
			operation = resource.Operation
		} else if resource.Operation != operation {
			reasons = append(reasons, fmt.Sprintf("pipeline %s mixes operations %q and %q", pipelineID, operation, resource.Operation))
		}
		if existing, found := byStage[resource.Stage]; found {
			reasons = append(reasons, fmt.Sprintf("pipeline %s has multiple %q resources: %s and %s", pipelineID, resource.Stage, existing.Name, resource.Name))
			continue
		}
		byStage[resource.Stage] = resource
		if expected := kindForStage(resource.Stage); expected == "" {
			reasons = append(reasons, fmt.Sprintf("%s %s has unsupported stage %q", resource.Kind, resource.Name, resource.Stage))
		} else if resource.Kind != expected {
			reasons = append(reasons, fmt.Sprintf("stage %q is represented by %s %s, expected %s", resource.Stage, resource.Kind, resource.Name, expected))
		}
	}
	identity := Identity{SourcePVC: sourcePVC, PipelineID: pipelineID, Operation: operation}
	if err := validateIdentity(identity); err != nil {
		reasons = append(reasons, err.Error())
	}
	return identity, byStage, reasons
}

func reconstructGroup(sourcePVC, pipelineID string, resources []ObservedResource) State {
	identity, byStage, reasons := describeGroup(sourcePVC, pipelineID, resources)
	repositoryStages := 0
	for stage := range byStage {
		if isRepositoryStage(stage) {
			repositoryStages++
		}
	}
	if repositoryStages == len(byStage) && repositoryStages == 1 {
		return reconstructRepositoryHelper(identity, byStage, reasons)
	}
	operation := identity.Operation
	if IsRestoreOperation(operation) {
		return reconstructRestore(identity, byStage, reasons)
	}
	if operation == OperationBootstrapProbe {
		return reconstructBootstrapProbe(identity, byStage, reasons)
	}
	if operation == OperationBackup {
		return reconstructBackup(identity, byStage, reasons)
	}
	return NeedsAttention(sourcePVC, reasons...)
}

func validateFinalizedBackupSubset(byStage map[Stage]ObservedResource, finalization FinalizationRecord) []string {
	reasons := validateSubsetStages(byStage, StageRepositoryInspect, StageRepositoryInit, StageSnapshot, StageClone, StageBackup, StageVerificationVolume, StageVerification, StageRepositoryCommit)
	reasons = append(reasons, validateSubsetRelationships(byStage)...)

	if finalization.Status == FinalizationVerificationFailed {
		state := reconstructBackup(Identity{SourcePVC: firstSource(byStage), PipelineID: firstPipeline(byStage), Operation: OperationBackup}, byStage, nil)
		if state.Phase() != PhaseVerificationJobCompleted || state.Outcome() != OutcomeFailed {
			reasons = append(reasons, "VerificationFailed requires the complete failed verification evidence group")
		}
		return reasons
	}
	if finalization.Status != FinalizationSucceeded && finalization.Status != FinalizationNeedsAttention {
		if resource, found := byStage[StageVerificationVolume]; found {
			reasons = append(reasons, fmt.Sprintf("durable status %q cannot finalize verification PVC %s", finalization.Status, resource.Name))
		}
		if resource, found := byStage[StageVerification]; found {
			reasons = append(reasons, fmt.Sprintf("durable status %q cannot finalize verification Job %s", finalization.Status, resource.Name))
		}
	}

	for stage, resource := range byStage {
		if resource.Kind != ResourceJob {
			continue
		}
		if !resource.JobComplete {
			reasons = append(reasons, fmt.Sprintf("durably finalized pipeline still has active %q Job %s", stage, resource.Name))
			continue
		}
		wantSucceeded := false
		switch stage {
		case StageRepositoryInspect, StageRepositoryInit:
			wantSucceeded = true
		case StageBackup:
			wantSucceeded = finalization.Status == FinalizationSucceeded || finalization.Status == FinalizationVerificationFailed || finalization.Status == FinalizationNeedsAttention
		case StageVerification:
			wantSucceeded = finalization.Status == FinalizationSucceeded || finalization.Status == FinalizationNeedsAttention
		case StageRepositoryCommit:
			wantSucceeded = finalization.Status == FinalizationSucceeded
		}
		if resource.JobSucceeded != wantSucceeded {
			reasons = append(reasons, fmt.Sprintf("Job %s success=%t conflicts with durable status %q", resource.Name, resource.JobSucceeded, finalization.Status))
		}
	}
	if finalization.Status == FinalizationSucceeded {
		if finalization.ResticSnapshotID == "" {
			reasons = append(reasons, "successful backup finalization is missing the exact Restic snapshot ID")
		}
		for _, resource := range byStage {
			if resource.ResticSnapshotID != "" && resource.ResticSnapshotID != finalization.ResticSnapshotID {
				reasons = append(reasons, fmt.Sprintf("%s %s references Restic snapshot %q, durable result records %q", resource.Kind, resource.Name, resource.ResticSnapshotID, finalization.ResticSnapshotID))
			}
		}
		commitJob, found := byStage[StageRepositoryCommit]
		if found && (!commitJob.JobComplete || !commitJob.JobSucceeded) {
			reasons = append(reasons, fmt.Sprintf("repository commit Job %s is not terminal-succeeded", commitJob.Name))
		}
		if found {
			if commitJob.RepositoryScope != finalization.RepositoryScope || commitJob.RepositoryCommitID != finalization.CommitID ||
				commitJob.ResticSnapshotID != finalization.ResticSnapshotID || commitJob.RepositoryVerificationStatus != finalization.VerificationStatus ||
				commitJob.RepositoryVerificationCompletedAt != finalization.VerificationCompletedAt {
				reasons = append(reasons, "repository commit request contradicts durable source-PVC finalization")
			}
		}
	}
	return reasons
}

func validateFinalizedRestoreSubset(byStage map[Stage]ObservedResource, finalization FinalizationRecord) []string {
	reasons := validateSubsetStages(byStage, StageRestore, StageRepositoryRestoreResolve, StageRepositoryRestoreValidate)
	if resolver, found := byStage[StageRepositoryRestoreResolve]; found {
		if !resolver.JobComplete {
			reasons = append(reasons, fmt.Sprintf("durably finalized pipeline still has active restore resolver Job %s", resolver.Name))
		} else {
			wantSucceeded := finalization.Status == FinalizationRepositoryMissing
			if resolver.JobSucceeded != wantSucceeded {
				reasons = append(reasons, fmt.Sprintf("restore resolver Job %s success=%t conflicts with durable status %q", resolver.Name, resolver.JobSucceeded, finalization.Status))
			}
		}
	}
	job, found := byStage[StageRestore]
	if found {
		if !job.JobComplete {
			reasons = append(reasons, fmt.Sprintf("durably finalized pipeline still has active restore Job %s", job.Name))
		} else {
			_, hasValidation := byStage[StageRepositoryRestoreValidate]
			wantSucceeded := finalization.Status == FinalizationSucceeded || (finalization.Status == FinalizationFailed && hasValidation)
			if job.JobSucceeded != wantSucceeded {
				reasons = append(reasons, fmt.Sprintf("restore Job %s success=%t conflicts with durable status %q and validation evidence=%t", job.Name, job.JobSucceeded, finalization.Status, hasValidation))
			}
		}
	}
	if validation, found := byStage[StageRepositoryRestoreValidate]; found {
		if !validation.JobComplete {
			reasons = append(reasons, fmt.Sprintf("durably finalized pipeline still has active restore validation Job %s", validation.Name))
		} else if validation.JobSucceeded != (finalization.Status == FinalizationSucceeded) {
			reasons = append(reasons, fmt.Sprintf("restore validation Job %s success=%t conflicts with durable status %q", validation.Name, validation.JobSucceeded, finalization.Status))
		}
	}
	if finalization.Status == FinalizationSucceeded && finalization.ResticSnapshotID == "" {
		reasons = append(reasons, "successful restore finalization is missing the exact Restic snapshot ID")
	}
	if job.SnapshotName != "" && job.SnapshotName != finalization.ResticSnapshotID {
		reasons = append(reasons, "restore Job snapshot identity contradicts durable source-PVC finalization")
	}
	return reasons
}

func validateFinalizedProbeSubset(byStage map[Stage]ObservedResource, finalization FinalizationRecord) []string {
	reasons := validateSubsetStages(byStage, StageBootstrapProbe)
	job, found := byStage[StageBootstrapProbe]
	if !found {
		return reasons
	}
	if !job.JobComplete {
		return append(reasons, fmt.Sprintf("durably finalized pipeline still has active bootstrap probe Job %s", job.Name))
	}
	wantSucceeded := finalization.Status == FinalizationBootstrapRequired || finalization.Status == FinalizationRepositoryMissing
	if job.JobSucceeded != wantSucceeded {
		reasons = append(reasons, fmt.Sprintf("bootstrap probe Job %s success=%t conflicts with durable status %q", job.Name, job.JobSucceeded, finalization.Status))
	}
	return reasons
}

func validateSubsetStages(byStage map[Stage]ObservedResource, allowed ...Stage) []string {
	valid := make(map[Stage]bool, len(allowed))
	for _, stage := range allowed {
		valid[stage] = true
	}
	var reasons []string
	for stage, resource := range byStage {
		if !valid[stage] {
			reasons = append(reasons, fmt.Sprintf("%s %s has stage %q incompatible with finalized operation", resource.Kind, resource.Name, stage))
		}
	}
	return reasons
}

func validateSubsetRelationships(byStage map[Stage]ObservedResource) []string {
	var reasons []string
	expected := map[string]string{}
	setExpected := func(kind, value string) {
		if value == "" {
			return
		}
		if current := expected[kind]; current == "" {
			expected[kind] = value
		} else if current != value {
			reasons = append(reasons, fmt.Sprintf("finalized resource subset mixes %s relationships %q and %q", kind, current, value))
		}
	}
	if resource, found := byStage[StageSnapshot]; found {
		setExpected("snapshot", resource.Name)
	}
	if resource, found := byStage[StageClone]; found {
		setExpected("clone PVC", resource.Name)
	}
	if resource, found := byStage[StageVerificationVolume]; found {
		setExpected("restore PVC", resource.Name)
	}
	for _, resource := range byStage {
		setExpected("snapshot", resource.SnapshotName)
		setExpected("clone PVC", resource.ClonePVCName)
		setExpected("restore PVC", resource.RestorePVCName)
	}
	return reasons
}

func artifactsFromObserved(byStage map[Stage]ObservedResource) Artifacts {
	artifacts := Artifacts{}
	if resource, found := byStage[StageSnapshot]; found {
		artifacts.Snapshot = resource.Name
	}
	if resource, found := byStage[StageClone]; found {
		artifacts.ClonePVC = resource.Name
	}
	if resource, found := byStage[StageBackup]; found {
		artifacts.BackupJob = resource.Name
	}
	if resource, found := byStage[StageVerificationVolume]; found {
		artifacts.VerificationPVC = resource.Name
	}
	if resource, found := byStage[StageVerification]; found {
		artifacts.VerificationJob = resource.Name
	}
	if resource, found := byStage[StageRestore]; found {
		artifacts.RestoreJob, artifacts.RestoreSelector = resource.Name, resource.SnapshotName
		artifacts.RestoreRequest = resource.RestoreRequest
	}
	if resource, found := byStage[StageBootstrapProbe]; found {
		artifacts.BootstrapProbeJob = resource.Name
	}
	for _, stage := range []Stage{StageRepositoryInspect, StageRepositoryInit, StageRepositoryCommit, StageRepositoryRestoreResolve, StageRepositoryRestoreValidate, StageRetention} {
		if resource, found := byStage[stage]; found {
			artifacts.RepositoryJob = resource.Name
			artifacts.setRepositoryArtifact(stage, resource.Name, resource.RepositoryRequest)
		}
	}
	for _, resource := range byStage {
		if artifacts.ResticSnapshotID == "" && resource.ResticSnapshotID != "" {
			artifacts.ResticSnapshotID = resource.ResticSnapshotID
		}
	}
	return artifacts
}

func (a *Artifacts) setRepositoryArtifact(stage Stage, name, request string) {
	switch stage {
	case StageRepositoryInspect:
		a.RepositoryInspectJob, a.RepositoryInspectRequest = name, request
	case StageRepositoryInit:
		a.RepositoryInitJob, a.RepositoryInitRequest = name, request
	case StageRepositoryCommit:
		a.RepositoryCommitJob, a.RepositoryCommitRequest = name, request
	case StageRepositoryRestoreResolve:
		a.RepositoryRestoreResolveJob, a.RepositoryRestoreResolveRequest = name, request
	case StageRepositoryRestoreValidate:
		a.RepositoryRestoreValidateJob, a.RepositoryRestoreValidateRequest = name, request
	case StageRetention:
		a.RetentionJob, a.RetentionRequest = name, request
	}
}

func validFinalizationStatus(operation Operation, status FinalizationStatus) bool {
	switch operation {
	case OperationBackup:
		return status == FinalizationSucceeded || status == FinalizationFailed || status == FinalizationVerificationFailed || status == FinalizationBootstrapRequired || status == FinalizationSafetyLockRejected || status == FinalizationNeedsAttention
	case OperationRestore, OperationBootstrapRestore:
		return status == FinalizationSucceeded || status == FinalizationFailed || status == FinalizationRepositoryMissing || status == FinalizationRepositoryStateMissing || status == FinalizationNeedsAttention
	case OperationBootstrapProbe:
		return status == FinalizationFailed || status == FinalizationBootstrapRequired || status == FinalizationSafetyLockRejected || status == FinalizationRepositoryMissing
	default:
		return false
	}
}

func finalizationOutcome(status FinalizationStatus) Outcome {
	switch status {
	case FinalizationSucceeded:
		return OutcomeSucceeded
	case FinalizationBootstrapRequired, FinalizationRepositoryMissing:
		return OutcomeNoOp
	default:
		return OutcomeFailed
	}
}

func firstSource(byStage map[Stage]ObservedResource) string {
	for _, resource := range byStage {
		return resource.SourcePVC
	}
	return ""
}

func firstPipeline(byStage map[Stage]ObservedResource) string {
	for _, resource := range byStage {
		return resource.PipelineID
	}
	return ""
}

func reconstructBootstrapProbe(identity Identity, byStage map[Stage]ObservedResource, reasons []string) State {
	if len(byStage) != 1 {
		reasons = append(reasons, "bootstrap probe pipeline must contain exactly one probe Job")
	}
	job, found := byStage[StageBootstrapProbe]
	if !found {
		reasons = append(reasons, "bootstrap probe pipeline is missing its probe Job")
	} else if job.RestorePVCName != identity.SourcePVC {
		reasons = append(reasons, fmt.Sprintf("bootstrap probe Job %s targets PVC %q, expected %q", job.Name, job.RestorePVCName, identity.SourcePVC))
	}
	if len(reasons) > 0 {
		return NeedsAttention(identity.SourcePVC, reasons...)
	}
	phase, outcome := PhaseBootstrapProbeActive, OutcomeUnknown
	if job.JobComplete {
		phase = PhaseBootstrapProbeCompleted
		outcome = runnerOutcome(job.JobSucceeded)
	}
	return State{
		phase: phase, outcome: outcome, identity: identity,
		artifacts: Artifacts{BootstrapProbeJob: job.Name},
	}
}

func reconstructRepositoryHelper(identity Identity, byStage map[Stage]ObservedResource, reasons []string) State {
	if len(byStage) != 1 {
		reasons = append(reasons, "repository-state pipeline must contain exactly one helper Job before sequencing is enabled")
	}
	var stage Stage
	var job ObservedResource
	for observedStage, resource := range byStage {
		stage, job = observedStage, resource
	}
	active, completed := repositoryPhases(stage)
	if active == "" {
		reasons = append(reasons, fmt.Sprintf("unsupported repository-state stage %q", stage))
	}
	if len(reasons) > 0 {
		return NeedsAttention(identity.SourcePVC, reasons...)
	}
	phase, outcome := active, OutcomeUnknown
	if job.JobComplete {
		phase = completed
		outcome = runnerOutcome(job.JobSucceeded)
	}
	artifacts := artifactsFromObserved(byStage)
	artifacts.RepositoryJob = job.Name
	return State{phase: phase, outcome: outcome, identity: identity, artifacts: artifacts}
}

func repositoryPhases(stage Stage) (Phase, Phase) {
	switch stage {
	case StageRepositoryInspect:
		return PhaseRepositoryInspectActive, PhaseRepositoryInspectCompleted
	case StageRepositoryInit:
		return PhaseRepositoryInitActive, PhaseRepositoryInitCompleted
	case StageRepositoryCommit:
		return PhaseRepositoryCommitActive, PhaseRepositoryCommitCompleted
	case StageRepositoryRestoreResolve:
		return PhaseRepositoryRestoreResolveActive, PhaseRepositoryRestoreResolveCompleted
	case StageRepositoryRestoreValidate:
		return PhaseRepositoryRestoreValidateActive, PhaseRepositoryRestoreValidateCompleted
	case StageRetention:
		return PhaseRetentionActive, PhaseRetentionCompleted
	default:
		return "", ""
	}
}

func isRepositoryStage(stage Stage) bool {
	active, _ := repositoryPhases(stage)
	return active != ""
}

func reconstructRestore(identity Identity, byStage map[Stage]ObservedResource, reasons []string) State {
	job, found := byStage[StageRestore]
	if !found {
		reasons = append(reasons, "restore pipeline is missing its restore Job")
	}
	if job.SnapshotName == "" {
		reasons = append(reasons, fmt.Sprintf("restore Job %s is missing its snapshot selector relationship", job.Name))
	}
	if len(reasons) > 0 {
		return NeedsAttention(identity.SourcePVC, reasons...)
	}
	if validate, found := byStage[StageRepositoryRestoreValidate]; found {
		if len(byStage) != 2 || !job.JobComplete || !job.JobSucceeded {
			return NeedsAttention(identity.SourcePVC, "restore validation requires exactly one successful terminal restore Job and one validation Job")
		}
		phase, outcome := PhaseRepositoryRestoreValidateActive, OutcomeUnknown
		if validate.JobComplete {
			phase, outcome = PhaseRepositoryRestoreValidateCompleted, runnerOutcome(validate.JobSucceeded)
		}
		artifacts := artifactsFromObserved(byStage)
		artifacts.RepositoryJob = validate.Name
		return State{phase: phase, outcome: outcome, identity: identity, artifacts: artifacts}
	}
	if len(byStage) != 1 {
		reasons = append(reasons, "restore pipeline must contain exactly one restore Job before validation")
		return NeedsAttention(identity.SourcePVC, reasons...)
	}
	phase, outcome := PhaseRestoreJobActive, OutcomeUnknown
	if job.JobComplete {
		phase = PhaseRestoreJobCompleted
		outcome = runnerOutcome(job.JobSucceeded)
	}
	return State{
		phase: phase, outcome: outcome, identity: identity,
		artifacts: Artifacts{RestoreJob: job.Name, RestoreSelector: job.SnapshotName, ResticSnapshotID: job.ResticSnapshotID},
	}
}

func reconstructBackup(identity Identity, byStage map[Stage]ObservedResource, reasons []string) State {
	for stage := range byStage {
		if stage == StageRestore {
			reasons = append(reasons, "backup pipeline contains a restore Job")
		}
	}
	snapshot, hasSnapshot := byStage[StageSnapshot]
	clone, hasClone := byStage[StageClone]
	backupJob, hasBackupJob := byStage[StageBackup]
	verificationPVC, hasVerificationPVC := byStage[StageVerificationVolume]
	verificationJob, hasVerificationJob := byStage[StageVerification]
	inspectJob, hasInspectJob := byStage[StageRepositoryInspect]
	initJob, hasInitJob := byStage[StageRepositoryInit]
	commitJob, hasCommitJob := byStage[StageRepositoryCommit]
	if _, found := byStage[StageRetention]; found {
		reasons = append(reasons, "backup pipeline contains retention before Phase 4 sequencing")
	}
	if hasInitJob && (!hasInspectJob || !inspectJob.JobComplete || !inspectJob.JobSucceeded) {
		reasons = append(reasons, fmt.Sprintf("repository initialization Job %s requires a terminal-succeeded inspection Job", initJob.Name))
	}
	if (hasSnapshot || hasClone || hasBackupJob || hasVerificationPVC || hasVerificationJob || hasCommitJob) && hasInspectJob && (!inspectJob.JobComplete || !inspectJob.JobSucceeded) {
		reasons = append(reasons, "data-path resources require terminal-succeeded repository inspection")
	}
	if (hasSnapshot || hasClone || hasBackupJob || hasVerificationPVC || hasVerificationJob || hasCommitJob) && hasInitJob && (!initJob.JobComplete || !initJob.JobSucceeded) {
		reasons = append(reasons, "data-path resources require terminal-succeeded repository initialization")
	}

	if !hasSnapshot && (hasClone || hasBackupJob || hasVerificationPVC || hasVerificationJob || hasCommitJob) {
		reasons = append(reasons, "backup pipeline is missing its VolumeSnapshot")
	}
	if hasSnapshot && snapshot.SnapshotName != snapshot.Name {
		reasons = append(reasons, fmt.Sprintf("VolumeSnapshot %s names related snapshot %s", snapshot.Name, snapshot.SnapshotName))
	}
	if hasClone {
		if !hasSnapshot {
			reasons = append(reasons, fmt.Sprintf("clone PVC %s has no pipeline VolumeSnapshot", clone.Name))
		} else if clone.SnapshotName != snapshot.Name {
			reasons = append(reasons, fmt.Sprintf("clone PVC %s references snapshot %q, expected %q", clone.Name, clone.SnapshotName, snapshot.Name))
		}
		if clone.ClonePVCName != clone.Name {
			reasons = append(reasons, fmt.Sprintf("clone PVC %s names related clone %s", clone.Name, clone.ClonePVCName))
		}
	}
	if hasBackupJob {
		validateRelationships(&reasons, backupJob, snapshot.Name, clone.Name, "")
		if !hasClone {
			reasons = append(reasons, fmt.Sprintf("backup Job %s has no pipeline clone PVC", backupJob.Name))
		}
	}
	if hasVerificationPVC {
		validateRelationships(&reasons, verificationPVC, snapshot.Name, clone.Name, verificationPVC.Name)
		if verificationPVC.ResticSnapshotID == "" {
			reasons = append(reasons, fmt.Sprintf("verification PVC %s is missing its exact Restic snapshot ID", verificationPVC.Name))
		}
		if !hasBackupJob || !backupJob.JobComplete || !backupJob.JobSucceeded {
			reasons = append(reasons, fmt.Sprintf("verification PVC %s requires a succeeded backup Job", verificationPVC.Name))
		}
	}
	if hasVerificationJob {
		validateRelationships(&reasons, verificationJob, snapshot.Name, clone.Name, verificationPVC.Name)
		if !hasVerificationPVC {
			reasons = append(reasons, fmt.Sprintf("verification Job %s has no pipeline verification PVC", verificationJob.Name))
		} else if verificationJob.ResticSnapshotID != verificationPVC.ResticSnapshotID {
			reasons = append(reasons, fmt.Sprintf("verification Job %s references Restic snapshot %q, expected %q", verificationJob.Name, verificationJob.ResticSnapshotID, verificationPVC.ResticSnapshotID))
		}
	}
	if hasCommitJob {
		if !hasInspectJob {
			reasons = append(reasons, fmt.Sprintf("repository commit Job %s has no pipeline inspection evidence", commitJob.Name))
		}
		if !hasBackupJob || !backupJob.JobComplete || !backupJob.JobSucceeded {
			reasons = append(reasons, fmt.Sprintf("repository commit Job %s requires a succeeded candidate backup Job", commitJob.Name))
		}
		if hasVerificationJob && (!verificationJob.JobComplete || !verificationJob.JobSucceeded) {
			reasons = append(reasons, fmt.Sprintf("repository commit Job %s cannot follow failed or active verification", commitJob.Name))
		}
		switch commitJob.RepositoryVerificationStatus {
		case "succeeded":
			if !hasVerificationPVC || !hasVerificationJob || !verificationJob.JobComplete || !verificationJob.JobSucceeded {
				reasons = append(reasons, fmt.Sprintf("verified repository commit Job %s requires complete succeeded verification evidence", commitJob.Name))
			}
		case "not-required":
			if hasVerificationPVC || hasVerificationJob {
				reasons = append(reasons, fmt.Sprintf("not-required repository commit Job %s contradicts verification resources", commitJob.Name))
			}
		default:
			reasons = append(reasons, fmt.Sprintf("repository commit Job %s has unsupported verification status %q", commitJob.Name, commitJob.RepositoryVerificationStatus))
		}
		if commitJob.ResticSnapshotID == "" {
			reasons = append(reasons, fmt.Sprintf("repository commit Job %s is missing its exact candidate snapshot relationship", commitJob.Name))
		} else if hasVerificationPVC && commitJob.ResticSnapshotID != verificationPVC.ResticSnapshotID {
			reasons = append(reasons, fmt.Sprintf("repository commit Job %s references Restic snapshot %q, expected %q", commitJob.Name, commitJob.ResticSnapshotID, verificationPVC.ResticSnapshotID))
		}
	}

	switch {
	case hasCommitJob:
	case hasVerificationJob:
	case hasVerificationPVC:
	case hasBackupJob:
	case hasClone:
	case hasSnapshot:
	case hasInitJob:
	case hasInspectJob:
	default:
		reasons = append(reasons, "backup pipeline contains no recognized resources")
	}
	if len(reasons) > 0 {
		return NeedsAttention(identity.SourcePVC, reasons...)
	}

	artifacts := artifactsFromObserved(byStage)
	if !hasSnapshot {
		if hasInitJob {
			phase, outcome := PhaseRepositoryInitActive, OutcomeUnknown
			if initJob.JobComplete {
				phase, outcome = PhaseRepositoryInitCompleted, runnerOutcome(initJob.JobSucceeded)
			}
			artifacts.RepositoryJob = initJob.Name
			return State{phase: phase, outcome: outcome, identity: identity, artifacts: artifacts}
		}
		if hasInspectJob {
			phase, outcome := PhaseRepositoryInspectActive, OutcomeUnknown
			if inspectJob.JobComplete {
				phase, outcome = PhaseRepositoryInspectCompleted, runnerOutcome(inspectJob.JobSucceeded)
			}
			artifacts.RepositoryJob = inspectJob.Name
			return State{phase: phase, outcome: outcome, identity: identity, artifacts: artifacts}
		}
	}

	phase, outcome := PhaseSnapshotReady, OutcomeUnknown
	if !hasClone {
		return State{phase: phase, outcome: outcome, identity: identity, artifacts: artifacts}
	}
	phase = PhaseCloneReady
	if !hasBackupJob {
		return State{phase: phase, outcome: outcome, identity: identity, artifacts: artifacts}
	}
	phase = PhaseBackupJobActive
	if backupJob.JobComplete {
		phase = PhaseBackupJobCompleted
		outcome = runnerOutcome(backupJob.JobSucceeded)
	}
	if hasCommitJob {
		phase, outcome = PhaseRepositoryCommitActive, OutcomeUnknown
		if commitJob.JobComplete {
			phase, outcome = PhaseRepositoryCommitCompleted, runnerOutcome(commitJob.JobSucceeded)
		}
		artifacts.RepositoryJob = commitJob.Name
		return State{phase: phase, outcome: outcome, identity: identity, artifacts: artifacts}
	}
	if !hasVerificationPVC {
		return State{phase: phase, outcome: outcome, identity: identity, artifacts: artifacts}
	}
	phase, outcome = PhaseVerificationVolumeReady, OutcomeUnknown
	if !hasVerificationJob {
		return State{phase: phase, outcome: outcome, identity: identity, artifacts: artifacts}
	}
	phase = PhaseVerificationJobActive
	if verificationJob.JobComplete {
		phase = PhaseVerificationJobCompleted
		outcome = runnerOutcome(verificationJob.JobSucceeded)
	}
	return State{phase: phase, outcome: outcome, identity: identity, artifacts: artifacts}
}

func runnerOutcome(succeeded bool) Outcome {
	if succeeded {
		return OutcomeSucceeded
	}
	return OutcomeFailed
}

func validateRelationships(reasons *[]string, resource ObservedResource, snapshot, clone, restore string) {
	for _, relation := range []struct {
		name     string
		actual   string
		expected string
	}{
		{name: "snapshot", actual: resource.SnapshotName, expected: snapshot},
		{name: "clone PVC", actual: resource.ClonePVCName, expected: clone},
		{name: "restore PVC", actual: resource.RestorePVCName, expected: restore},
	} {
		if relation.expected != "" && relation.actual != relation.expected {
			*reasons = append(*reasons, fmt.Sprintf("%s %s references %s %q, expected %q", resource.Kind, resource.Name, relation.name, relation.actual, relation.expected))
		}
	}
}

func kindForStage(stage Stage) ResourceKind {
	switch stage {
	case StageSnapshot:
		return ResourceSnapshot
	case StageClone, StageVerificationVolume:
		return ResourcePVC
	case StageBackup, StageVerification, StageRestore, StageBootstrapProbe, StageRepositoryInspect, StageRepositoryInit, StageRepositoryCommit, StageRepositoryRestoreResolve, StageRepositoryRestoreValidate, StageRetention:
		return ResourceJob
	default:
		return ""
	}
}
