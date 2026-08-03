package repositorystate

import (
	"bytes"
	"fmt"
	"os"
	"path/filepath"
	"sort"

	"github.com/daleajackson/restic-k8s-backup/internal/repository"
)

func (e *Engine) findActionableRetentionLedger(state inspectedState) (maintenanceLedger, bool, error) {
	root := filepath.Join(e.paths.Maintenance, "retention")
	entries, err := os.ReadDir(root)
	if os.IsNotExist(err) {
		return maintenanceLedger{}, false, nil
	}
	if err != nil {
		return maintenanceLedger{}, false, fmt.Errorf("list retention maintenance actions: %w", err)
	}
	names := make([]string, 0, len(entries))
	for _, entry := range entries {
		if !entry.IsDir() {
			return maintenanceLedger{}, false, fmt.Errorf("retention maintenance root contains non-directory entry %q", entry.Name())
		}
		if _, err := repository.ParseMaintenanceID(entry.Name()); err != nil {
			return maintenanceLedger{}, false, fmt.Errorf("retention maintenance root contains invalid action %q: %w", entry.Name(), err)
		}
		names = append(names, entry.Name())
	}
	sort.Strings(names)
	var actionable []maintenanceLedger
	for _, name := range names {
		ledger, err := e.inspectRetentionLedger(repository.MaintenanceID(name))
		if err != nil {
			return maintenanceLedger{}, false, err
		}
		isActionable := ledger.State == MaintenanceIntentOnly || (ledger.State == MaintenanceTerminalFailed && ledger.Attempt == 1)
		if !isActionable {
			continue
		}
		if err := matchIntentProof(state, ledger.Intent); err != nil {
			return maintenanceLedger{}, false, fmt.Errorf("actionable retention ledger %s no longer matches current HEAD: %w", name, err)
		}
		actionable = append(actionable, ledger)
	}
	if len(actionable) > 1 {
		return maintenanceLedger{}, false, fmt.Errorf("multiple actionable retention ledgers exist for current HEAD")
	}
	if len(actionable) == 0 {
		candidate := repository.MaintenanceID(e.config.Request.PipelineID)
		path, _ := e.paths.RetentionDirectory(candidate)
		if _, err := os.Lstat(path); err == nil {
			return maintenanceLedger{}, false, fmt.Errorf("new explicit maintenance ID %s collides with an existing ledger", candidate)
		} else if !os.IsNotExist(err) {
			return maintenanceLedger{}, false, fmt.Errorf("inspect proposed explicit maintenance ID: %w", err)
		}
		return maintenanceLedger{}, false, nil
	}
	return actionable[0], true, nil
}

type MaintenanceState string

const (
	MaintenanceAbsent            MaintenanceState = "absent"
	MaintenanceIntentOnly        MaintenanceState = "intent-only"
	MaintenanceTerminalSucceeded MaintenanceState = "terminal-succeeded"
	MaintenanceTerminalFailed    MaintenanceState = "terminal-failed"
)

type maintenanceLedger struct {
	State   MaintenanceState
	Attempt int
	Intent  repository.RetentionIntent
	Result  *repository.RetentionResult
}

func (e *Engine) inspectRetentionLedger(maintenanceID repository.MaintenanceID) (maintenanceLedger, error) {
	directory, err := e.paths.RetentionDirectory(maintenanceID)
	if err != nil {
		return maintenanceLedger{}, err
	}
	info, err := os.Lstat(directory)
	if os.IsNotExist(err) {
		return maintenanceLedger{State: MaintenanceAbsent}, nil
	}
	if err != nil {
		return maintenanceLedger{}, fmt.Errorf("inspect retention ledger: %w", err)
	}
	if info.Mode()&os.ModeSymlink != 0 || !info.IsDir() {
		return maintenanceLedger{}, fmt.Errorf("retention ledger path must be a real directory")
	}
	entries, err := os.ReadDir(directory)
	if err != nil {
		return maintenanceLedger{}, fmt.Errorf("list retention ledger: %w", err)
	}
	allowed := map[string]bool{
		"attempt-1-intent.json": true,
		"attempt-1-result.json": true,
		"attempt-2-intent.json": true,
		"attempt-2-result.json": true,
	}
	for _, entry := range entries {
		if !allowed[entry.Name()] || entry.IsDir() {
			return maintenanceLedger{}, fmt.Errorf("retention ledger contains unexpected entry %q", entry.Name())
		}
	}

	intents := make(map[int]repository.RetentionIntent)
	results := make(map[int]repository.RetentionResult)
	for attempt := 1; attempt <= 2; attempt++ {
		intentPath, _ := e.paths.RetentionIntent(maintenanceID, attempt)
		resultPath, _ := e.paths.RetentionResult(maintenanceID, attempt)
		if exists, existsErr := pathExists(intentPath); existsErr != nil {
			return maintenanceLedger{}, existsErr
		} else if exists {
			data, readErr := e.files.read(intentPath)
			if readErr != nil {
				return maintenanceLedger{}, readErr
			}
			intent, parseErr := repository.ParseRetentionIntent(data)
			if parseErr != nil {
				return maintenanceLedger{}, fmt.Errorf("parse attempt %d retention intent: %w", attempt, parseErr)
			}
			if intent.MaintenanceID != maintenanceID || intent.Attempt != attempt || intent.RepositoryScope != e.config.Request.RepositoryScope || intent.Namespace != e.config.Request.Namespace || intent.PVC != e.config.Request.PVC {
				return maintenanceLedger{}, fmt.Errorf("attempt %d retention intent identity contradicts requested ledger", attempt)
			}
			intents[attempt] = intent
		}
		if exists, existsErr := pathExists(resultPath); existsErr != nil {
			return maintenanceLedger{}, existsErr
		} else if exists {
			intent, ok := intents[attempt]
			if !ok {
				return maintenanceLedger{}, fmt.Errorf("attempt %d retention result exists without intent", attempt)
			}
			data, readErr := e.files.read(resultPath)
			if readErr != nil {
				return maintenanceLedger{}, readErr
			}
			result, parseErr := repository.ParseRetentionResult(data)
			if parseErr != nil {
				return maintenanceLedger{}, fmt.Errorf("parse attempt %d retention result: %w", attempt, parseErr)
			}
			if verifyErr := result.VerifyIntent(intent); verifyErr != nil {
				return maintenanceLedger{}, fmt.Errorf("verify attempt %d retention result: %w", attempt, verifyErr)
			}
			results[attempt] = result
		}
	}

	firstIntent, hasFirstIntent := intents[1]
	firstResult, hasFirstResult := results[1]
	secondIntent, hasSecondIntent := intents[2]
	secondResult, hasSecondResult := results[2]
	if !hasFirstIntent {
		if hasFirstResult || hasSecondIntent || hasSecondResult {
			return maintenanceLedger{}, fmt.Errorf("retention ledger skips attempt 1")
		}
		return maintenanceLedger{State: MaintenanceAbsent}, nil
	}
	if hasSecondIntent {
		if !hasFirstResult || firstResult.Status != repository.RetentionFailed {
			return maintenanceLedger{}, fmt.Errorf("retention attempt 2 requires a terminal failed attempt 1")
		}
		if err := sameMaintenanceAction(firstIntent, secondIntent); err != nil {
			return maintenanceLedger{}, err
		}
	}
	if hasSecondResult && !hasSecondIntent {
		return maintenanceLedger{}, fmt.Errorf("retention attempt 2 result exists without intent")
	}
	if hasSecondIntent {
		if hasSecondResult {
			return terminalLedger(2, secondIntent, secondResult), nil
		}
		return maintenanceLedger{State: MaintenanceIntentOnly, Attempt: 2, Intent: secondIntent}, nil
	}
	if hasFirstResult {
		return terminalLedger(1, firstIntent, firstResult), nil
	}
	return maintenanceLedger{State: MaintenanceIntentOnly, Attempt: 1, Intent: firstIntent}, nil
}

func terminalLedger(attempt int, intent repository.RetentionIntent, result repository.RetentionResult) maintenanceLedger {
	state := MaintenanceTerminalFailed
	if result.Status == repository.RetentionSucceeded {
		state = MaintenanceTerminalSucceeded
	}
	resultCopy := result
	return maintenanceLedger{State: state, Attempt: attempt, Intent: intent, Result: &resultCopy}
}

func sameMaintenanceAction(first, second repository.RetentionIntent) error {
	if first.RepositoryScope != second.RepositoryScope || first.Namespace != second.Namespace || first.PVC != second.PVC ||
		first.MaintenanceID != second.MaintenanceID || first.RepositoryID != second.RepositoryID || first.HEADGeneration != second.HEADGeneration ||
		first.CommitID != second.CommitID || first.CommitSHA256 != second.CommitSHA256 || first.SnapshotID != second.SnapshotID ||
		first.Policy != second.Policy || !equalStrings(first.SnapshotFilter.Tags, second.SnapshotFilter.Tags) {
		return fmt.Errorf("retention attempt 2 changes maintenance source, accepted HEAD, policy, or filter")
	}
	return nil
}

func equalStrings(left, right []string) bool {
	if len(left) != len(right) {
		return false
	}
	for i := range left {
		if left[i] != right[i] {
			return false
		}
	}
	return true
}

func (e *Engine) publishRetentionIntent(intent repository.RetentionIntent) error {
	ledger, err := e.inspectRetentionLedger(intent.MaintenanceID)
	if err != nil {
		return err
	}
	if ledger.State == MaintenanceIntentOnly && ledger.Attempt == intent.Attempt {
		if !equalRecord(ledger.Intent, intent) {
			return fmt.Errorf("existing retention intent contradicts requested canonical content")
		}
		return nil
	}
	if intent.Attempt == 1 {
		if ledger.State != MaintenanceAbsent {
			return fmt.Errorf("terminal retention action cannot be reopened")
		}
	} else if ledger.State != MaintenanceTerminalFailed || ledger.Attempt != 1 {
		return fmt.Errorf("retention attempt 2 requires terminal failed attempt 1")
	} else if err := sameMaintenanceAction(ledger.Intent, intent); err != nil {
		return err
	}
	data, err := repository.MarshalCanonical(intent)
	if err != nil {
		return err
	}
	path, _ := e.paths.RetentionIntent(intent.MaintenanceID, intent.Attempt)
	if err := inject(e.config.Fault, FaultBeforeIntentPublish); err != nil {
		return err
	}
	if err := e.publishIdempotent(path, data); err != nil {
		return err
	}
	if err := inject(e.config.Fault, FaultAfterIntentPublish); err != nil {
		return err
	}
	if err := inject(e.config.Fault, FaultDuringIntentReadback); err != nil {
		return err
	}
	readback, err := e.files.read(path)
	if err != nil {
		return err
	}
	if !bytes.Equal(readback, data) {
		return fmt.Errorf("retention intent readback differs from canonical publication")
	}
	return nil
}

func (e *Engine) publishRetentionResult(result repository.RetentionResult) error {
	ledger, err := e.inspectRetentionLedger(result.MaintenanceID)
	if err != nil {
		return err
	}
	if (ledger.State == MaintenanceTerminalSucceeded || ledger.State == MaintenanceTerminalFailed) && ledger.Attempt == result.Attempt {
		if ledger.Result == nil || !equalRecord(*ledger.Result, result) {
			return fmt.Errorf("existing retention result contradicts requested canonical content")
		}
		return nil
	}
	if ledger.State != MaintenanceIntentOnly || ledger.Attempt != result.Attempt {
		return fmt.Errorf("retention result requires the matching incomplete intent")
	}
	if err := result.VerifyIntent(ledger.Intent); err != nil {
		return err
	}
	data, err := repository.MarshalCanonical(result)
	if err != nil {
		return err
	}
	path, _ := e.paths.RetentionResult(result.MaintenanceID, result.Attempt)
	if err := inject(e.config.Fault, FaultBeforeResultPublish); err != nil {
		return err
	}
	if err := e.publishIdempotent(path, data); err != nil {
		return err
	}
	if err := inject(e.config.Fault, FaultAfterResultPublish); err != nil {
		return err
	}
	if err := inject(e.config.Fault, FaultDuringResultReadback); err != nil {
		return err
	}
	readback, err := e.files.read(path)
	if err != nil {
		return err
	}
	if !bytes.Equal(readback, data) {
		return fmt.Errorf("retention result readback differs from canonical publication")
	}
	return nil
}
