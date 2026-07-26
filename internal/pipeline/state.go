package pipeline

import (
	"fmt"
	"sort"
	"strings"
)

// Phase is the next explicit reconciliation point for one pipeline.
type Phase string

const (
	PhaseSkipped                  Phase = "skipped"
	PhaseReady                    Phase = "ready"
	PhaseSnapshotReady            Phase = "snapshot-ready"
	PhaseCloneReady               Phase = "clone-ready"
	PhaseBackupJobActive          Phase = "backup-job-active"
	PhaseBackupJobCompleted       Phase = "backup-job-completed"
	PhaseVerificationVolumeReady  Phase = "verification-volume-ready"
	PhaseVerificationJobActive    Phase = "verification-job-active"
	PhaseVerificationJobCompleted Phase = "verification-job-completed"
	PhaseRestoreJobActive         Phase = "restore-job-active"
	PhaseRestoreJobCompleted      Phase = "restore-job-completed"
	PhaseBootstrapProbeActive     Phase = "bootstrap-probe-active"
	PhaseBootstrapProbeCompleted  Phase = "bootstrap-probe-completed"
	PhaseCleanupOnly              Phase = "cleanup-only"
	PhaseNeedsAttention           Phase = "needs-attention"
)

// FinalizationStatus is the durable result recorded on the source PVC before
// ephemeral pipeline evidence is removed.
type FinalizationStatus string

const (
	FinalizationSucceeded          FinalizationStatus = "Succeeded"
	FinalizationFailed             FinalizationStatus = "Failed"
	FinalizationVerificationFailed FinalizationStatus = "VerificationFailed"
	FinalizationBootstrapRequired  FinalizationStatus = "BootstrapRequired"
	FinalizationSafetyLockRejected FinalizationStatus = "SafetyLockRejected"
	FinalizationRepositoryMissing  FinalizationStatus = "RepositoryMissing"
)

// FinalizationRecord is the typed subset of source-PVC annotations used to
// decide whether remaining resources are cleanup-only evidence. Parsing stays
// with the annotation-owning adapter; reconstruction validates the record
// against the resource group before trusting it.
type FinalizationRecord struct {
	PipelineID       string
	Operation        Operation
	Status           FinalizationStatus
	ResticSnapshotID string
	ValidationIssues []string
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
	Kind             ResourceKind
	Name             string
	SourcePVC        string
	PipelineID       string
	Operation        Operation
	Stage            Stage
	SnapshotName     string
	ClonePVCName     string
	RestorePVCName   string
	ResticSnapshotID string
	JobComplete      bool
	JobSucceeded     bool
	Deleting         bool
	ValidationIssues []string
}

type resourceGroup struct {
	identity          Identity
	snapshot          string
	clonePVC          string
	backupJob         string
	verificationPVC   string
	verificationJob   string
	restoreJob        string
	bootstrapProbeJob string
	selector          string
	resticSnapshotID  string
}

// State is a closed, immutable pipeline state. Its implementation is private,
// so callers can inspect it and request legal transitions but cannot assemble
// inconsistent field sets or add unvalidated state variants.
type State interface {
	pipelineState()
	Phase() Phase
	Outcome() Outcome
	Identity() Identity
	SnapshotName() string
	ClonePVCName() string
	BackupJobName() string
	VerificationPVCName() string
	VerificationJobName() string
	RestoreJobName() string
	BootstrapProbeJobName() string
	RestoreSelector() string
	ResticSnapshotID() string
	FinalizationStatus() FinalizationStatus
	PreserveEvidence() bool
	Reasons() []string
	ActiveRunner() bool
	WithSnapshot(string) (State, error)
	WithClone(string) (State, error)
	WithBackupJob(string) (State, error)
	WithVerificationPVC(string, string) (State, error)
	WithVerificationJob(string) (State, error)
	WithRestoreJob(string, string) (State, error)
	WithBootstrapProbeJob(string) (State, error)
	CompleteRunner(bool) (State, error)
}

type state struct {
	phase        Phase
	outcome      Outcome
	group        resourceGroup
	finalization FinalizationStatus
	reasons      []string
}

func Ready(identity Identity) (State, error) {
	if err := validateIdentity(identity); err != nil {
		return nil, err
	}
	return &state{phase: PhaseReady, outcome: OutcomeUnknown, group: resourceGroup{identity: identity}}, nil
}

func Skipped(sourcePVC string) State {
	return &state{phase: PhaseSkipped, outcome: OutcomeNoOp, group: resourceGroup{identity: Identity{SourcePVC: sourcePVC}}}
}

func NeedsAttention(sourcePVC string, reasons ...string) State {
	cleaned := make([]string, 0, len(reasons))
	for _, reason := range reasons {
		if reason = strings.TrimSpace(reason); reason != "" {
			cleaned = append(cleaned, reason)
		}
	}
	sort.Strings(cleaned)
	return &state{
		phase: PhaseNeedsAttention, outcome: OutcomeNeedsAttention,
		group: resourceGroup{identity: Identity{SourcePVC: sourcePVC}}, reasons: cleaned,
	}
}

func (*state) pipelineState() {}

func (s *state) Phase() Phase { return s.phase }

func (s *state) Outcome() Outcome { return s.outcome }

func (s *state) Identity() Identity { return s.group.identity }

func (s *state) SnapshotName() string { return s.group.snapshot }

func (s *state) ClonePVCName() string { return s.group.clonePVC }

func (s *state) BackupJobName() string { return s.group.backupJob }

func (s *state) VerificationPVCName() string { return s.group.verificationPVC }

func (s *state) VerificationJobName() string { return s.group.verificationJob }

func (s *state) RestoreJobName() string { return s.group.restoreJob }

func (s *state) BootstrapProbeJobName() string { return s.group.bootstrapProbeJob }

func (s *state) RestoreSelector() string { return s.group.selector }

func (s *state) ResticSnapshotID() string { return s.group.resticSnapshotID }

func (s *state) FinalizationStatus() FinalizationStatus { return s.finalization }

func (s *state) PreserveEvidence() bool {
	return s.phase == PhaseCleanupOnly && s.finalization == FinalizationVerificationFailed
}

func (s *state) Reasons() []string { return append([]string(nil), s.reasons...) }

func (s *state) ActiveRunner() bool {
	return s.phase == PhaseBackupJobActive || s.phase == PhaseVerificationJobActive || s.phase == PhaseRestoreJobActive || s.phase == PhaseBootstrapProbeActive
}

func (s *state) WithSnapshot(name string) (State, error) {
	if s.phase != PhaseReady || s.group.identity.Operation != OperationBackup {
		return nil, fmt.Errorf("cannot create snapshot from phase %q for operation %q", s.phase, s.group.identity.Operation)
	}
	if name == "" {
		return nil, fmt.Errorf("snapshot name is required")
	}
	next := s.copy()
	next.phase = PhaseSnapshotReady
	next.group.snapshot = name
	return next, nil
}

func (s *state) WithClone(name string) (State, error) {
	if s.phase != PhaseSnapshotReady {
		return nil, fmt.Errorf("cannot create clone from phase %q", s.phase)
	}
	if name == "" {
		return nil, fmt.Errorf("clone PVC name is required")
	}
	next := s.copy()
	next.phase = PhaseCloneReady
	next.group.clonePVC = name
	return next, nil
}

func (s *state) WithBackupJob(name string) (State, error) {
	if s.phase != PhaseCloneReady {
		return nil, fmt.Errorf("cannot create backup Job from phase %q", s.phase)
	}
	if name == "" {
		return nil, fmt.Errorf("backup Job name is required")
	}
	next := s.copy()
	next.phase = PhaseBackupJobActive
	next.group.backupJob = name
	return next, nil
}

func (s *state) WithVerificationPVC(name, resticSnapshotID string) (State, error) {
	if s.phase != PhaseBackupJobCompleted || s.outcome != OutcomeSucceeded {
		return nil, fmt.Errorf("cannot create verification PVC from phase %q with outcome %q", s.phase, s.outcome)
	}
	if name == "" || resticSnapshotID == "" {
		return nil, fmt.Errorf("verification PVC name and Restic snapshot ID are required")
	}
	next := s.copy()
	next.phase = PhaseVerificationVolumeReady
	next.outcome = OutcomeUnknown
	next.group.verificationPVC = name
	next.group.resticSnapshotID = resticSnapshotID
	return next, nil
}

func (s *state) WithVerificationJob(name string) (State, error) {
	if s.phase != PhaseVerificationVolumeReady {
		return nil, fmt.Errorf("cannot create verification Job from phase %q", s.phase)
	}
	if name == "" {
		return nil, fmt.Errorf("verification Job name is required")
	}
	next := s.copy()
	next.phase = PhaseVerificationJobActive
	next.group.verificationJob = name
	return next, nil
}

func (s *state) WithRestoreJob(selector, name string) (State, error) {
	if s.phase != PhaseReady || !IsRestoreOperation(s.group.identity.Operation) {
		return nil, fmt.Errorf("cannot create restore Job from phase %q for operation %q", s.phase, s.group.identity.Operation)
	}
	if selector == "" || name == "" {
		return nil, fmt.Errorf("restore selector and Job name are required")
	}
	next := s.copy()
	next.phase = PhaseRestoreJobActive
	next.group.selector = selector
	next.group.restoreJob = name
	return next, nil
}

func (s *state) WithBootstrapProbeJob(name string) (State, error) {
	if s.phase != PhaseReady || s.group.identity.Operation != OperationBootstrapProbe {
		return nil, fmt.Errorf("cannot create bootstrap probe Job from phase %q for operation %q", s.phase, s.group.identity.Operation)
	}
	if name == "" {
		return nil, fmt.Errorf("bootstrap probe Job name is required")
	}
	next := s.copy()
	next.phase = PhaseBootstrapProbeActive
	next.group.bootstrapProbeJob = name
	return next, nil
}

func (s *state) CompleteRunner(succeeded bool) (State, error) {
	next := s.copy()
	if succeeded {
		next.outcome = OutcomeSucceeded
	} else {
		next.outcome = OutcomeFailed
	}
	switch s.phase {
	case PhaseBackupJobActive:
		next.phase = PhaseBackupJobCompleted
	case PhaseVerificationJobActive:
		next.phase = PhaseVerificationJobCompleted
	case PhaseRestoreJobActive:
		next.phase = PhaseRestoreJobCompleted
	case PhaseBootstrapProbeActive:
		next.phase = PhaseBootstrapProbeCompleted
	default:
		return nil, fmt.Errorf("cannot complete runner from phase %q", s.phase)
	}
	return next, nil
}

func (s *state) copy() *state {
	copy := *s
	copy.reasons = append([]string(nil), s.reasons...)
	return &copy
}

func validateIdentity(identity Identity) error {
	if identity.SourcePVC == "" || identity.PipelineID == "" {
		return fmt.Errorf("source PVC and pipeline ID are required")
	}
	if identity.Operation != OperationBackup && identity.Operation != OperationBootstrapProbe && !IsRestoreOperation(identity.Operation) {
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
		return &state{phase: PhaseReady, outcome: OutcomeUnknown, group: resourceGroup{identity: Identity{SourcePVC: sourcePVC}}}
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

	group := groupFromObserved(identity, byStage)
	if group.resticSnapshotID == "" {
		group.resticSnapshotID = finalization.ResticSnapshotID
	}
	return &state{
		phase: PhaseCleanupOnly, outcome: finalizationOutcome(finalization.Status),
		group: group, finalization: finalization.Status,
	}
}

func describeGroup(sourcePVC, pipelineID string, resources []ObservedResource) (Identity, map[Stage]ObservedResource, []string) {
	reasons := make([]string, 0)
	byStage := make(map[Stage]ObservedResource)
	var operation Operation
	for _, resource := range resources {
		if resource.Operation != OperationBackup && resource.Operation != OperationBootstrapProbe && !IsRestoreOperation(resource.Operation) {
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
	reasons := validateSubsetStages(byStage, StageSnapshot, StageClone, StageBackup, StageVerificationVolume, StageVerification)
	reasons = append(reasons, validateSubsetRelationships(byStage)...)

	if finalization.Status == FinalizationVerificationFailed {
		state := reconstructBackup(Identity{SourcePVC: firstSource(byStage), PipelineID: firstPipeline(byStage), Operation: OperationBackup}, byStage, nil)
		if state.Phase() != PhaseVerificationJobCompleted || state.Outcome() != OutcomeFailed {
			reasons = append(reasons, "VerificationFailed requires the complete failed verification evidence group")
		}
		return reasons
	}
	if finalization.Status != FinalizationSucceeded {
		if resource, found := byStage[StageVerificationVolume]; found {
			reasons = append(reasons, fmt.Sprintf("durable status %q cannot finalize verification PVC %s", finalization.Status, resource.Name))
		}
		if resource, found := byStage[StageVerification]; found {
			reasons = append(reasons, fmt.Sprintf("durable status %q cannot finalize verification Job %s", finalization.Status, resource.Name))
		}
	}

	wantSucceeded := finalization.Status == FinalizationSucceeded
	for stage, resource := range byStage {
		if resource.Kind != ResourceJob {
			continue
		}
		if !resource.JobComplete {
			reasons = append(reasons, fmt.Sprintf("durably finalized pipeline still has active %q Job %s", stage, resource.Name))
			continue
		}
		if stage == StageVerification && !wantSucceeded {
			reasons = append(reasons, fmt.Sprintf("durable status %q cannot finalize a verification Job", finalization.Status))
		} else if resource.JobSucceeded != wantSucceeded {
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
	}
	return reasons
}

func validateFinalizedRestoreSubset(byStage map[Stage]ObservedResource, finalization FinalizationRecord) []string {
	reasons := validateSubsetStages(byStage, StageRestore)
	job, found := byStage[StageRestore]
	if found {
		if !job.JobComplete {
			reasons = append(reasons, fmt.Sprintf("durably finalized pipeline still has active restore Job %s", job.Name))
		} else if job.JobSucceeded != (finalization.Status == FinalizationSucceeded) {
			reasons = append(reasons, fmt.Sprintf("restore Job %s success=%t conflicts with durable status %q", job.Name, job.JobSucceeded, finalization.Status))
		}
	}
	if finalization.Status == FinalizationSucceeded && finalization.ResticSnapshotID == "" {
		reasons = append(reasons, "successful restore finalization is missing the exact Restic snapshot ID")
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

func groupFromObserved(identity Identity, byStage map[Stage]ObservedResource) resourceGroup {
	group := resourceGroup{identity: identity}
	if resource, found := byStage[StageSnapshot]; found {
		group.snapshot = resource.Name
	}
	if resource, found := byStage[StageClone]; found {
		group.clonePVC = resource.Name
	}
	if resource, found := byStage[StageBackup]; found {
		group.backupJob = resource.Name
	}
	if resource, found := byStage[StageVerificationVolume]; found {
		group.verificationPVC = resource.Name
	}
	if resource, found := byStage[StageVerification]; found {
		group.verificationJob = resource.Name
	}
	if resource, found := byStage[StageRestore]; found {
		group.restoreJob, group.selector = resource.Name, resource.SnapshotName
	}
	if resource, found := byStage[StageBootstrapProbe]; found {
		group.bootstrapProbeJob = resource.Name
	}
	for _, resource := range byStage {
		if group.resticSnapshotID == "" && resource.ResticSnapshotID != "" {
			group.resticSnapshotID = resource.ResticSnapshotID
		}
	}
	return group
}

func validFinalizationStatus(operation Operation, status FinalizationStatus) bool {
	switch operation {
	case OperationBackup:
		return status == FinalizationSucceeded || status == FinalizationFailed || status == FinalizationVerificationFailed || status == FinalizationBootstrapRequired || status == FinalizationSafetyLockRejected
	case OperationRestore, OperationBootstrapRestore:
		return status == FinalizationSucceeded || status == FinalizationFailed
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
	state, _ := Ready(identity)
	state, _ = state.WithBootstrapProbeJob(job.Name)
	if job.JobComplete {
		state, _ = state.CompleteRunner(job.JobSucceeded)
	}
	return state
}

func reconstructRestore(identity Identity, byStage map[Stage]ObservedResource, reasons []string) State {
	if len(byStage) != 1 {
		reasons = append(reasons, "restore pipeline must contain exactly one restore Job")
	}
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
	state, _ := Ready(identity)
	state, _ = state.WithRestoreJob(job.SnapshotName, job.Name)
	if job.JobComplete {
		state, _ = state.CompleteRunner(job.JobSucceeded)
	}
	return state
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

	if !hasSnapshot {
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

	switch {
	case hasVerificationJob:
	case hasVerificationPVC:
	case hasBackupJob:
	case hasClone:
	case hasSnapshot:
	default:
		reasons = append(reasons, "backup pipeline contains no recognized resources")
	}
	if len(reasons) > 0 {
		return NeedsAttention(identity.SourcePVC, reasons...)
	}

	state, _ := Ready(identity)
	state, _ = state.WithSnapshot(snapshot.Name)
	if !hasClone {
		return state
	}
	state, _ = state.WithClone(clone.Name)
	if !hasBackupJob {
		return state
	}
	state, _ = state.WithBackupJob(backupJob.Name)
	if backupJob.JobComplete {
		state, _ = state.CompleteRunner(backupJob.JobSucceeded)
	}
	if !hasVerificationPVC {
		return state
	}
	state, _ = state.WithVerificationPVC(verificationPVC.Name, verificationPVC.ResticSnapshotID)
	if !hasVerificationJob {
		return state
	}
	state, _ = state.WithVerificationJob(verificationJob.Name)
	if verificationJob.JobComplete {
		state, _ = state.CompleteRunner(verificationJob.JobSucceeded)
	}
	return state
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
	case StageBackup, StageVerification, StageRestore, StageBootstrapProbe:
		return ResourceJob
	default:
		return ""
	}
}
