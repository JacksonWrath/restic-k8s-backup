package config

import (
	"flag"
	"fmt"
	"io"
	"regexp"
	"strings"
	"time"

	"github.com/daleajackson/restic-k8s-backup/internal/repository"
	"github.com/daleajackson/restic-k8s-backup/internal/restic"
)

var resticSnapshotIDPattern = regexp.MustCompile(`^[0-9a-fA-F]{1,64}$`)

const (
	DefaultResticImage    = ""
	DefaultCleanupTimeout = 10 * time.Minute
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

type Config struct {
	Namespace               string
	ResticSecretNamespace   string
	NFSServer               string
	NFSPath                 string
	NFSSubpath              string
	NFSCSIDriver            string
	DefaultSnapshotClass    string
	ResticSecretName        string
	ResticSecretKey         string
	ResticImage             string
	ClusterName             string
	RepositoryScope         string
	DefaultKeepDaily        int
	DefaultKeepWeekly       int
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
	flags := newFlagSet(&cfg, io.Discard)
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

	if err := cfg.Validate(); err != nil {
		return Config{}, err
	}
	return cfg, nil
}

func (cfg Config) Validate() error {
	var problems []string
	if cfg.DefaultKeepDaily < 0 {
		problems = append(problems, "--default-keep-daily must be non-negative")
	}
	if cfg.DefaultKeepWeekly < 0 {
		problems = append(problems, "--default-keep-weekly must be non-negative")
	}
	if cfg.DefaultKeepDaily == 0 && cfg.DefaultKeepWeekly == 0 {
		problems = append(problems, "--default-keep-daily and --default-keep-weekly cannot both be zero because Restic requires at least one retention policy")
	}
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
		if cfg.RestoreOnly || cfg.CleanupManagedResources {
			problems = append(problems, "--run-retention-maintenance cannot be combined with --restore-only or --cleanup-managed-resources")
		}
	}
	if _, err := repository.ParseScope(cfg.RepositoryScope); err != nil {
		problems = append(problems, "--repository-scope: "+err.Error())
	}
	switch strings.ToLower(cfg.LogLevel) {
	case "debug", "info", "warn", "error":
	default:
		problems = append(problems, "--log-level must be one of debug, info, warn, or error")
	}

	createsJobs := !cfg.DryRun && !cfg.CleanupManagedResources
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
		if cfg.DefaultSnapshotClass == "" && cfg.RunRetentionMaintenance == "" {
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
	flags := newFlagSet(&cfg, &output)
	flags.PrintDefaults()
	return output.String()
}

func newFlagSet(cfg *Config, output io.Writer) *flag.FlagSet {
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
	flags.StringVar(&cfg.RepositoryScope, "repository-scope", "", "Stable repository backup-domain identity. Defaults to cluster-name when valid.")
	flags.IntVar(&cfg.DefaultKeepDaily, "default-keep-daily", 7, "Default keep-daily retention value.")
	flags.IntVar(&cfg.DefaultKeepWeekly, "default-keep-weekly", 4, "Default keep-weekly retention value.")
	flags.IntVar(&cfg.MaxConcurrentJobs, "max-concurrent-jobs", 3, "Maximum number of active Restic backup, verification, and restore Jobs.")
	flags.StringVar(&cfg.LogLevel, "log-level", "info", "Log level: debug, info, warn, error.")
	flags.BoolVar(&cfg.DryRun, "dry-run", false, "Print planned actions without creating or deleting resources.")
	flags.BoolVar(&cfg.RestoreOnly, "restore-only", false, "Skip regular backups and only process restore triggers or auto-restores.")
	flags.StringVar(&cfg.RunRetentionMaintenance, "run-retention-maintenance", "", "Run finite retention-only maintenance for one namespace/pvc target.")
	flags.BoolVar(&cfg.CleanupManagedResources, "cleanup-managed-resources", false, "Explicitly delete owned pipeline resources and unused managed NFS infrastructure in the target scope, then exit.")
	flags.DurationVar(&cfg.CleanupTimeout, "cleanup-timeout", DefaultCleanupTimeout, "Overall deadline for explicit managed-resource cleanup.")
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
