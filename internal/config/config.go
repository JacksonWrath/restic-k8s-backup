package config

import (
	"flag"
	"fmt"
	"io"
	"regexp"
	"strconv"
	"strings"
	"time"

	"github.com/daleajackson/restic-k8s-backup/internal/repository"
	"github.com/daleajackson/restic-k8s-backup/internal/restic"
	"github.com/daleajackson/restic-k8s-backup/internal/run"
)

var resticSnapshotIDPattern = regexp.MustCompile(`^[0-9a-fA-F]{1,64}$`)

const (
	DefaultResticImage    = ""
	DefaultCleanupTimeout = 10 * time.Minute
	DefaultMaxWorkers     = 1
)

const (
	jobNameEnv                        = "JOB_NAME"
	podNamespaceEnv                   = "POD_NAMESPACE"
	kubeconfigEnv                     = "KUBECONFIG"
	restoreVerificationIntervalEnv    = "RESTORE_VERIFICATION_INTERVAL"
	mutateVerificationSnapshotTestEnv = "RESTORE_VERIFICATION_TEST_MUTATE_SNAPSHOT"
	runnerPendingTimeoutTestEnv       = "RUNNER_PENDING_TIMEOUT_TEST"
)

// TestHooks contains fault injection settings used only by end-to-end tests.
// They remain environment-driven so the existing minikube scenario can enable
// them without adding test behavior to the public CLI.
type TestHooks struct {
	MutateVerificationSnapshot bool
	RunnerPendingTimeout       time.Duration
}

// Mode selects one finite orchestrator invocation. Normal mode performs due
// backups, restore-only mode performs only explicit restores, and cleanup mode
// deletes label-authorized managed Kubernetes resources.
type Mode string

const (
	ModeNormal      Mode = "normal"
	ModeRestoreOnly Mode = "restore-only"
	ModeCleanup     Mode = "cleanup"
)

func (mode Mode) Validate() error {
	switch mode {
	case ModeNormal, ModeRestoreOnly, ModeCleanup:
		return nil
	default:
		return fmt.Errorf("mode must be %q, %q, or %q", ModeNormal, ModeRestoreOnly, ModeCleanup)
	}
}

type Config struct {
	Namespace             string
	ResticSecretNamespace string
	NFSServer             string
	NFSPath               string
	NFSSubpath            string
	NFSCSIDriver          string
	DefaultSnapshotClass  string
	ResticSecretName      string
	ResticSecretKey       string
	ResticImage           string
	ClusterName           string
	RepositoryScope       string
	DefaultKeepDaily      int
	DefaultKeepWeekly     int
	BackupInterval        time.Duration
	VerificationInterval  time.Duration
	PruneInterval         time.Duration
	MaxWorkers            int
	WorkerActiveDeadline  time.Duration
	Mode                  Mode

	// The following fields remain only while the pre-cutover runtime imports
	// them. S5 removes their flags, parsing, and consumers together.
	MaxConcurrentJobs       int
	RestoreVerifyInterval   time.Duration
	LogLevel                string
	DryRun                  bool
	CurrentJobName          string
	RestoreOnly             bool
	RunRetentionMaintenance string
	CleanupManagedResources bool
	CleanupTimeout          time.Duration
	Kubeconfig              string
	TestHooks               TestHooks
}

// Load parses command-line arguments and environment variables without using
// the process-global flag set or terminating the process.
func Load(args []string, lookupEnv func(string) (string, bool)) (Config, error) {
	var cfg Config
	flags := newFlagSet(&cfg, io.Discard, true)
	if err := flags.Parse(args); err != nil {
		return Config{}, err
	}
	if flags.NArg() != 0 {
		return Config{}, fmt.Errorf("unexpected positional arguments: %s", strings.Join(flags.Args(), " "))
	}

	trimStrings(&cfg)
	if lookupEnv == nil {
		lookupEnv = func(string) (string, bool) { return "", false }
	}

	cfg.CurrentJobName = envValue(lookupEnv, jobNameEnv)
	cfg.Kubeconfig = envValue(lookupEnv, kubeconfigEnv)
	if cfg.ResticSecretNamespace == "" {
		cfg.ResticSecretNamespace = envValue(lookupEnv, podNamespaceEnv)
	}
	if cfg.ResticSecretNamespace == "" && cfg.Namespace != "" {
		cfg.ResticSecretNamespace = cfg.Namespace
	}
	if cfg.ResticSecretNamespace == "" {
		cfg.ResticSecretNamespace = "default"
	}
	if cfg.RepositoryScope == "" {
		cfg.RepositoryScope = cfg.ClusterName
	}
	mode, err := modeFromLegacyFlags(cfg.RestoreOnly, cfg.CleanupManagedResources)
	if err != nil {
		return Config{}, err
	}
	cfg.Mode = mode

	if cfg.Mode != ModeCleanup {
		if value := envValue(lookupEnv, restoreVerificationIntervalEnv); value != "" {
			duration, err := time.ParseDuration(value)
			if err != nil {
				return Config{}, fmt.Errorf("invalid %s %q: %w", restoreVerificationIntervalEnv, value, err)
			}
			cfg.RestoreVerifyInterval = duration
		}

		if value := envValue(lookupEnv, mutateVerificationSnapshotTestEnv); value != "" {
			enabled, err := parseBool(value)
			if err != nil {
				return Config{}, fmt.Errorf("invalid %s %q: %w", mutateVerificationSnapshotTestEnv, value, err)
			}
			cfg.TestHooks.MutateVerificationSnapshot = enabled
		}
		if value := envValue(lookupEnv, runnerPendingTimeoutTestEnv); value != "" {
			duration, err := time.ParseDuration(value)
			if err != nil || duration <= 0 {
				return Config{}, fmt.Errorf("invalid %s %q: expected a positive duration", runnerPendingTimeoutTestEnv, value)
			}
			cfg.TestHooks.RunnerPendingTimeout = duration
		}
	}

	if err := cfg.Validate(); err != nil {
		return Config{}, err
	}
	return cfg, nil
}

func (cfg Config) Validate() error {
	var problems []string
	if err := cfg.Mode.Validate(); err != nil {
		problems = append(problems, err.Error())
	}
	if _, err := repository.ParseScope(cfg.ClusterName); err != nil {
		problems = append(problems, "--cluster-name: "+err.Error())
	}

	if cfg.Mode != ModeCleanup && !cfg.DryRun {
		if _, err := cfg.DefaultRetentionPolicy(); err != nil {
			problems = append(problems, "default retention policy: "+err.Error())
		}
		if cfg.BackupInterval <= 0 {
			problems = append(problems, "--backup-interval must be positive")
		}
		if cfg.VerificationInterval < 0 {
			problems = append(problems, "--verification-interval must be non-negative")
		}
		if cfg.PruneInterval <= 0 {
			problems = append(problems, "--prune-interval must be positive")
		}
		if cfg.MaxWorkers < 1 {
			problems = append(problems, "--max-workers must be at least 1")
		}
		if cfg.WorkerActiveDeadline <= 0 {
			problems = append(problems, "--worker-active-deadline must be positive")
		}
	}

	// Cleanup authorization uses only the final stable installation identity.
	// It deliberately does not require or validate historical repository, NFS,
	// worker, or legacy-maintenance configuration.
	if cfg.Mode != ModeCleanup {
		// Retain the old validation while its pre-cutover callers remain. A
		// legacy dry run intentionally bypasses worker inputs until S5 removes
		// it.
		if cfg.MaxConcurrentJobs < 1 {
			problems = append(problems, "--max-concurrent-jobs must be at least 1")
		}
		if cfg.RestoreVerifyInterval < 0 {
			problems = append(problems, restoreVerificationIntervalEnv+" must be non-negative")
		}
		if cfg.CleanupTimeout <= 0 {
			problems = append(problems, "--cleanup-timeout must be positive")
		}
		if cfg.RunRetentionMaintenance != "" {
			namespace, _, err := ParseRetentionMaintenanceTarget(cfg.RunRetentionMaintenance)
			if err != nil {
				problems = append(problems, "--run-retention-maintenance: "+err.Error())
			} else if cfg.Namespace != "" && cfg.Namespace != namespace {
				problems = append(problems, "--namespace must be empty or match the explicit retention target namespace")
			}
			if cfg.RestoreOnly {
				problems = append(problems, "--run-retention-maintenance cannot be combined with --restore-only")
			}
		}
		if _, err := repository.ParseScope(cfg.RepositoryScope); err != nil {
			problems = append(problems, "--repository-scope: "+err.Error())
		}
	}
	switch strings.ToLower(cfg.LogLevel) {
	case "debug", "info", "warn", "error":
	default:
		problems = append(problems, "--log-level must be one of debug, info, warn, or error")
	}

	createsJobs := !cfg.DryRun && cfg.Mode != ModeCleanup
	if createsJobs {
		if cfg.NFSServer == "" {
			problems = append(problems, "--nfs-server is required")
		}
		if cfg.NFSPath == "" {
			problems = append(problems, "--nfs-path is required")
		}
		if cfg.NFSCSIDriver == "" {
			problems = append(problems, "--nfs-csi-driver is required")
		}
		if cfg.DefaultSnapshotClass == "" && cfg.Mode == ModeNormal && cfg.RunRetentionMaintenance == "" {
			problems = append(problems, "--default-snapshot-class is required")
		}
		if cfg.ResticSecretNamespace == "" {
			problems = append(problems, "--restic-secret-namespace is required")
		}
		if cfg.ResticSecretName == "" {
			problems = append(problems, "--restic-secret-name is required")
		}
		if cfg.ResticSecretKey == "" {
			problems = append(problems, "--restic-secret-key is required")
		}
		if cfg.ResticImage == "" {
			problems = append(problems, "--restic-image is required")
		} else if err := restic.ValidateRunnerImage(cfg.ResticImage); err != nil {
			problems = append(problems, "--restic-image: "+err.Error())
		}
		if cfg.ClusterName == "" && cfg.RunRetentionMaintenance == "" {
			problems = append(problems, "--cluster-name is required")
		}
	}

	if len(problems) != 0 {
		return fmt.Errorf("invalid configuration: %s", strings.Join(problems, "; "))
	}
	return nil
}

func modeFromLegacyFlags(restoreOnly, cleanup bool) (Mode, error) {
	if restoreOnly && cleanup {
		return "", fmt.Errorf("invalid configuration: --restore-only cannot be combined with --cleanup-managed-resources")
	}
	if cleanup {
		return ModeCleanup, nil
	}
	if restoreOnly {
		return ModeRestoreOnly, nil
	}
	return ModeNormal, nil
}

// DefaultRetentionPolicy returns the validated retention policy used when a
// PVC does not override either configured value.
func (cfg Config) DefaultRetentionPolicy() (run.RetentionPolicy, error) {
	return run.NewRetentionPolicy(cfg.DefaultKeepDaily, cfg.DefaultKeepWeekly)
}

// ResolveRetentionPolicy applies the optional PVC overrides to the global
// defaults and returns the one policy value workers may apply to Restic.
func (cfg Config) ResolveRetentionPolicy(annotations map[string]string) (run.RetentionPolicy, error) {
	daily := cfg.DefaultKeepDaily
	weekly := cfg.DefaultKeepWeekly
	var err error
	if value, ok := annotations[run.AnnotationRetentionKeepDaily]; ok {
		daily, err = parseRetentionOverride(run.AnnotationRetentionKeepDaily, value)
		if err != nil {
			return run.RetentionPolicy{}, err
		}
	}
	if value, ok := annotations[run.AnnotationRetentionKeepWeekly]; ok {
		weekly, err = parseRetentionOverride(run.AnnotationRetentionKeepWeekly, value)
		if err != nil {
			return run.RetentionPolicy{}, err
		}
	}
	return run.NewRetentionPolicy(daily, weekly)
}

func parseRetentionOverride(annotation, value string) (int, error) {
	parsed, err := strconv.Atoi(strings.TrimSpace(value))
	if err != nil || parsed < 0 {
		return 0, fmt.Errorf("%s must be a non-negative integer", annotation)
	}
	return parsed, nil
}

// RestoreSnapshotOverride returns an optional PVC restore override. When one
// is present it must be the exact, lowercase Restic snapshot identity.
func RestoreSnapshotOverride(annotations map[string]string) (string, error) {
	value, present := annotations[run.AnnotationRestoreSnapshot]
	if !present || value == "" {
		return "", nil
	}
	if err := ValidateRestoreSnapshotOverride(value); err != nil {
		return "", err
	}
	return value, nil
}

// ValidateRestoreSnapshotOverride rejects Restic prefixes and symbolic
// selectors. Restore workers receive only an already selected full ID.
func ValidateRestoreSnapshotOverride(value string) error {
	if err := run.ValidateSnapshotID(value); err != nil {
		return fmt.Errorf("restore snapshot override: %w", err)
	}
	return nil
}

func ParseRetentionMaintenanceTarget(value string) (string, string, error) {
	parts := strings.Split(value, "/")
	if len(parts) != 2 || parts[0] == "" || parts[1] == "" {
		return "", "", fmt.Errorf("target must use exact namespace/pvc form")
	}
	source := repository.Source{Scope: "validation", Namespace: parts[0], PVC: parts[1]}
	if err := source.Validate(); err != nil {
		return "", "", err
	}
	return parts[0], parts[1], nil
}

// ValidateRestoreSelector accepts the documented restore selector forms: the
// literal "latest" or a full/uniquely identifying hexadecimal Restic snapshot
// ID prefix. Keeping this boundary strict also makes the value safe to pass to
// Kubernetes metadata and the current runner protocol.
func ValidateRestoreSelector(selector string) error {
	if selector == "latest" || resticSnapshotIDPattern.MatchString(selector) {
		return nil
	}
	return fmt.Errorf("restore selector must be %q or a 1-64 character hexadecimal Restic snapshot ID", "latest")
}

func Usage() string {
	var output strings.Builder
	output.WriteString("Usage of backup-orchestrator:\n")
	var cfg Config
	flags := newFlagSet(&cfg, &output, false)
	flags.PrintDefaults()
	return output.String()
}

func newFlagSet(cfg *Config, output io.Writer, includeLegacy bool) *flag.FlagSet {
	flags := flag.NewFlagSet("backup-orchestrator", flag.ContinueOnError)
	flags.SetOutput(output)
	flags.StringVar(&cfg.Namespace, "namespace", "", "Namespace containing PVCs to back up. Leave empty to scan all namespaces.")
	flags.StringVar(&cfg.ResticSecretNamespace, "restic-secret-namespace", "", "Namespace containing the shared restic password Secret. Defaults to the controller namespace when available.")
	flags.StringVar(&cfg.NFSServer, "nfs-server", "", "External NFS server hostname or IP address.")
	flags.StringVar(&cfg.NFSPath, "nfs-path", "", "Export path on the external NFS server.")
	flags.StringVar(&cfg.NFSSubpath, "nfs-subpath", "", "Optional subpath within the NFS export path.")
	flags.StringVar(&cfg.NFSCSIDriver, "nfs-csi-driver", "nfs.csi.k8s.io", "CSI driver name for static NFS PersistentVolumes.")
	flags.StringVar(&cfg.DefaultSnapshotClass, "default-snapshot-class", "rook-ceph-block", "Default VolumeSnapshotClass to use when PVC annotations do not override it.")
	flags.StringVar(&cfg.ResticSecretName, "restic-secret-name", "restic-repository-password", "Precreated Secret in the orchestrator namespace containing the shared restic password.")
	flags.StringVar(&cfg.ResticSecretKey, "restic-secret-key", "password", "Key inside the precreated restic Secret that stores the password.")
	flags.StringVar(&cfg.ResticImage, "restic-image", DefaultResticImage, "Immutable combined project runner image used for every runner Job.")
	flags.StringVar(&cfg.ClusterName, "cluster-name", "kubernetes", "Value passed to restic --host for snapshots.")
	flags.IntVar(&cfg.DefaultKeepDaily, "default-keep-daily", 7, "Default keep-daily retention value.")
	flags.IntVar(&cfg.DefaultKeepWeekly, "default-keep-weekly", 4, "Default keep-weekly retention value.")
	flags.DurationVar(&cfg.BackupInterval, "backup-interval", 0, "Required interval between successful backups for a PVC.")
	flags.DurationVar(&cfg.VerificationInterval, "verification-interval", 0, "Interval between restore-and-compare verification attempts; zero disables verification.")
	flags.DurationVar(&cfg.PruneInterval, "prune-interval", 0, "Required interval between Restic prune operations for each repository.")
	flags.IntVar(&cfg.MaxWorkers, "max-workers", DefaultMaxWorkers, "Maximum number of active PVC backup and restore workers.")
	flags.DurationVar(&cfg.WorkerActiveDeadline, "worker-active-deadline", 0, "Required active deadline for each worker Job.")
	flags.StringVar(&cfg.LogLevel, "log-level", "info", "Log level: debug, info, warn, error.")
	flags.BoolVar(&cfg.RestoreOnly, "restore-only", false, "Run explicit restore-only mode.")
	flags.BoolVar(&cfg.CleanupManagedResources, "cleanup-managed-resources", false, "Delete managed Kubernetes resources selected by this installation's labels, then exit.")
	if includeLegacy {
		flags.StringVar(&cfg.RepositoryScope, "repository-scope", "", "")
		flags.IntVar(&cfg.MaxConcurrentJobs, "max-concurrent-jobs", 3, "")
		flags.BoolVar(&cfg.DryRun, "dry-run", false, "")
		flags.StringVar(&cfg.RunRetentionMaintenance, "run-retention-maintenance", "", "")
		flags.DurationVar(&cfg.CleanupTimeout, "cleanup-timeout", DefaultCleanupTimeout, "")
	}
	return flags
}

func trimStrings(cfg *Config) {
	cfg.Namespace = strings.TrimSpace(cfg.Namespace)
	cfg.ResticSecretNamespace = strings.TrimSpace(cfg.ResticSecretNamespace)
	cfg.NFSServer = strings.TrimSpace(cfg.NFSServer)
	cfg.NFSPath = strings.TrimSpace(cfg.NFSPath)
	cfg.NFSSubpath = strings.TrimSpace(cfg.NFSSubpath)
	cfg.NFSCSIDriver = strings.TrimSpace(cfg.NFSCSIDriver)
	cfg.DefaultSnapshotClass = strings.TrimSpace(cfg.DefaultSnapshotClass)
	cfg.ResticSecretName = strings.TrimSpace(cfg.ResticSecretName)
	cfg.ResticSecretKey = strings.TrimSpace(cfg.ResticSecretKey)
	cfg.ResticImage = strings.TrimSpace(cfg.ResticImage)
	cfg.ClusterName = strings.TrimSpace(cfg.ClusterName)
	cfg.RepositoryScope = strings.TrimSpace(cfg.RepositoryScope)
	cfg.RunRetentionMaintenance = strings.TrimSpace(cfg.RunRetentionMaintenance)
	cfg.LogLevel = strings.TrimSpace(cfg.LogLevel)
}

func envValue(lookupEnv func(string) (string, bool), name string) string {
	value, _ := lookupEnv(name)
	return strings.TrimSpace(value)
}

func parseBool(value string) (bool, error) {
	switch strings.ToLower(strings.TrimSpace(value)) {
	case "1", "true", "yes", "on":
		return true, nil
	case "0", "false", "no", "off":
		return false, nil
	default:
		return false, fmt.Errorf("expected a boolean value")
	}
}
