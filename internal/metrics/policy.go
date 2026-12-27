// Package metrics evaluates the backup policy against read-only PVC scans.
package metrics

import (
	"flag"
	"fmt"
	"io"
	"strings"
	"time"
	_ "time/tzdata" // The scratch exporter image has no system time-zone database.

	"github.com/daleajackson/restic-k8s-backup/internal/config"
	"github.com/daleajackson/restic-k8s-backup/internal/run"
	"github.com/robfig/cron/v3"
)

const clockSkew = 5 * time.Minute

type Policy struct {
	backup                        config.Config
	schedule                      *cron.SpecSchedule
	scanInterval, completionGrace time.Duration
}

func ParsePolicy(args []string, output io.Writer) (Policy, error) {
	var p Policy
	var schedule, zone string
	f := flag.NewFlagSet("backup-metrics-exporter", flag.ContinueOnError)
	f.SetOutput(output)
	p.backup.RegisterBackupPolicyFlags(f)
	f.StringVar(&schedule, "schedule", "", "CronJob schedule.")
	f.StringVar(&zone, "time-zone", "", "Effective CronJob time zone.")
	f.DurationVar(&p.scanInterval, "scan-interval", 0, "Time between PVC scans.")
	f.DurationVar(&p.completionGrace, "completion-grace", 0, "Time allowed to finish all worker waves after a scheduled wake.")
	if err := f.Parse(args); err != nil {
		return Policy{}, err
	}
	if f.NArg() != 0 {
		return Policy{}, fmt.Errorf("unexpected positional arguments")
	}
	// Omission must not silently widen the namespace scope or disable verification.
	set := make(map[string]bool)
	f.Visit(func(v *flag.Flag) { set[v.Name] = true })
	var missing []string
	f.VisitAll(func(v *flag.Flag) {
		if !set[v.Name] {
			missing = append(missing, "--"+v.Name)
		}
	})
	if len(missing) > 0 {
		return Policy{}, fmt.Errorf("missing required flags: %s", strings.Join(missing, ", "))
	}
	if err := p.backup.ValidateBackupPolicy(); err != nil {
		return Policy{}, err
	}
	if p.scanInterval <= 0 || p.completionGrace <= 0 {
		return Policy{}, fmt.Errorf("--scan-interval and --completion-grace must be positive")
	}
	if zone == "" || zone == "Local" {
		return Policy{}, fmt.Errorf("--time-zone must identify an explicit time zone")
	}
	loc, err := time.LoadLocation(zone)
	if err != nil {
		return Policy{}, fmt.Errorf("--time-zone: %w", err)
	}
	if strings.Contains(schedule, "=") {
		return Policy{}, fmt.Errorf("--schedule cannot override --time-zone")
	}
	parsed, err := cron.ParseStandard(schedule)
	if err != nil {
		return Policy{}, fmt.Errorf("--schedule: %w", err)
	}
	// Relative @every intervals have no calendar anchor from PVC metadata.
	spec, ok := parsed.(*cron.SpecSchedule)
	if !ok {
		return Policy{}, fmt.Errorf("--schedule must be a calendar schedule")
	}
	spec.Location = loc
	if spec.Next(time.Now()).IsZero() {
		return Policy{}, fmt.Errorf("--schedule has no upcoming wake")
	}
	p.schedule = spec
	return p, nil
}

func (p Policy) problems(a map[string]string, now time.Time) map[string]bool {
	problems := make(map[string]bool)
	if raw, ok := a[run.AnnotationBackupProblems]; ok {
		marker, err := run.ParseBackupProblems(raw)
		if err != nil {
			problems["invalid_state"] = true
		}
		for _, reason := range marker.Reasons {
			problems[string(reason)] = true
		}
	}

	// Validate each milestone independently so corrupt metadata cannot hide
	// other known failures or turn a malformed value into a missing one.
	readTime := func(key string) (time.Time, bool) {
		value, present := a[key]
		if !present {
			return time.Time{}, false
		}
		at, err := run.ParseMilestoneTime(value)
		if err != nil || at.IsZero() || at.After(now.Add(clockSkew)) {
			problems["invalid_state"] = true
			return time.Time{}, true
		}
		return at, true
	}
	if id, ok := a[run.AnnotationCurrentRun]; ok && run.ValidateID(id) != nil {
		problems["invalid_state"] = true
	}
	_, restoreTime := readTime(run.AnnotationLastRestoreCompletedAt)
	if snapshot, ok := a[run.AnnotationLastRestoreSnapshot]; ok != restoreTime || (ok && run.ValidateSnapshotID(snapshot) != nil) {
		problems["invalid_state"] = true
	}
	backup, hasBackup := readTime(run.AnnotationLastBackupCompletedAt)
	verification, hasVerification := readTime(run.AnnotationLastVerificationCompletedAt)
	prune, hasPrune := readTime(run.AnnotationLastPruneCompletedAt)
	id, hasRun := a[run.AnnotationLastBackupRun]
	if !hasRun && !hasBackup {
		problems["backup_missing"] = true
		if hasPrune || hasVerification {
			problems["invalid_state"] = true
		}
		return problems
	}
	if !hasBackup || backup.IsZero() || run.ValidateID(id) != nil {
		problems["invalid_state"] = true
		return problems
	}

	check := func(name string, at time.Time, present bool, interval time.Duration) {
		if !present {
			problems[name+"_missing"] = true
			return
		}
		if at.IsZero() {
			return
		}
		// Components wait for the next eligible backup. Next is exclusive,
		// so step back one nanosecond to include an exact scheduled wake.
		due := at.Add(interval).Add(p.backup.BackupInterval)
		wake := p.schedule.Next(due.Add(-time.Nanosecond))
		if wake.IsZero() {
			problems["invalid_state"] = true
		} else if now.After(wake.Add(p.completionGrace)) {
			problems[name+"_overdue"] = true
		}
	}
	check("backup", backup, hasBackup, 0)
	if p.backup.VerificationInterval > 0 {
		check("verification", verification, hasVerification, p.backup.VerificationInterval)
	}
	check("prune", prune, hasPrune, p.backup.PruneInterval)
	return problems
}

// Capacity issues have independent lifetimes. A failed restore and a failed
// verification can report the same reason on one PVC.
func capacityProblems(a map[string]string, problems map[string]bool) int64 {
	if _, err := run.ConfiguredCapacity(a); err != nil {
		problems["invalid_state"] = true
	}
	if code, ok := a[run.AnnotationRestoreCapacityProblem]; ok {
		switch code {
		case run.RestoreTargetENOSPC, run.RestoreTargetUndersized:
			problems[code] = true
		default:
			problems["invalid_state"] = true
		}
	}
	raw, ok := a[run.AnnotationVerificationCapacityWarning]
	if !ok {
		return 0
	}
	warning, err := run.ParseCapacityWarning(raw)
	if err != nil {
		problems["invalid_state"] = true
		return 0
	}
	problems[warning.Reason()] = true
	if a[run.AnnotationLastBackupRun] == "" {
		problems["invalid_state"] = true
	}
	if warning.Verified == "" {
		return 0
	}
	if a[run.AnnotationLastVerificationCompletedAt] == "" {
		problems["invalid_state"] = true
	}
	verified, _ := run.ParseCapacity(warning.Verified) // Validated by ParseCapacityWarning.
	return verified.Value()
}
