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
	"github.com/daleajackson/restic-k8s-backup/internal/run"
)

const DefaultMaxWorkers = 1

const localMinikubeImage = "homelab/backup-orchestrator:local"

var semanticVersionTag = regexp.MustCompile(`^v?(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)(?:-[0-9A-Za-z-]+(?:\.[0-9A-Za-z-]+)*)?(?:\+[0-9A-Za-z-]+(?:\.[0-9A-Za-z-]+)*)?$`)

type Mode string

const (
	ModeNormal      Mode = "normal"
	ModeRestoreOnly Mode = "restore-only"
	ModeCleanup     Mode = "cleanup"
)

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
	DefaultKeepDaily      int
	DefaultKeepWeekly     int
	BackupInterval        time.Duration
	VerificationInterval  time.Duration
	PruneInterval         time.Duration
	MaxWorkers            int
	WorkerActiveDeadline  time.Duration
	RecordBackupProblems  bool
	Mode                  Mode
	LogLevel              string
	Kubeconfig            string
}

func Load(args []string, lookup func(string) (string, bool)) (Config, error) {
	cfg := Config{Mode: ModeNormal}
	flags := newFlagSet(&cfg, io.Discard)
	if err := flags.Parse(args); err != nil {
		return Config{}, err
	}
	if flags.NArg() != 0 {
		return Config{}, fmt.Errorf("unexpected positional arguments: %s", strings.Join(flags.Args(), " "))
	}
	if lookup == nil {
		lookup = func(string) (string, bool) { return "", false }
	}
	if value, ok := lookup("POD_NAMESPACE"); ok && cfg.ResticSecretNamespace == "" {
		cfg.ResticSecretNamespace = strings.TrimSpace(value)
	}
	if cfg.ResticSecretNamespace == "" {
		cfg.ResticSecretNamespace = cfg.Namespace
	}
	if cfg.ResticSecretNamespace == "" {
		cfg.ResticSecretNamespace = "default"
	}
	if value, ok := lookup("KUBECONFIG"); ok {
		cfg.Kubeconfig = strings.TrimSpace(value)
	}
	trim(&cfg)
	if err := cfg.Validate(); err != nil {
		return Config{}, err
	}
	return cfg, nil
}

func (cfg Config) validateClusterName() error {
	if _, err := repository.NewRepositoryRef(cfg.ClusterName, "default", "validation"); err != nil {
		return fmt.Errorf("--cluster-name: %w", err)
	}
	return nil
}

// ValidateBackupPolicy checks only the settings shared with the read-only exporter.
func (cfg Config) ValidateBackupPolicy() error {
	if err := cfg.validateClusterName(); err != nil {
		return err
	}
	if cfg.Namespace != "" {
		if _, err := repository.NewRepositoryRef("validation", cfg.Namespace, "validation"); err != nil {
			return fmt.Errorf("--namespace: %w", err)
		}
	}
	var problems []string
	if cfg.BackupInterval <= 0 {
		problems = append(problems, "--backup-interval must be positive")
	}
	if cfg.VerificationInterval < 0 {
		problems = append(problems, "--verification-interval must be non-negative")
	}
	if cfg.PruneInterval <= 0 {
		problems = append(problems, "--prune-interval must be positive")
	}
	if cfg.WorkerActiveDeadline <= 0 {
		problems = append(problems, "--worker-active-deadline must be positive")
	}
	if len(problems) > 0 {
		return fmt.Errorf("invalid configuration: %s", strings.Join(problems, "; "))
	}
	return nil
}

func (cfg Config) Validate() error {
	if cfg.Mode != ModeNormal && cfg.Mode != ModeRestoreOnly && cfg.Mode != ModeCleanup {
		return fmt.Errorf("unsupported mode %q", cfg.Mode)
	}
	if cfg.RecordBackupProblems && cfg.Mode != ModeNormal {
		return fmt.Errorf("--record-backup-problems is only supported for normal backups")
	}
	if cfg.Mode == ModeCleanup {
		return cfg.validateClusterName()
	}
	if err := cfg.ValidateBackupPolicy(); err != nil {
		return err
	}
	if cfg.ResticSecretNamespace != "" {
		if _, err := repository.NewRepositoryRef("validation", cfg.ResticSecretNamespace, "validation"); err != nil {
			return fmt.Errorf("--restic-secret-namespace: %w", err)
		}
	}
	var problems []string
	if cfg.MaxWorkers < 1 {
		problems = append(problems, "--max-workers must be at least 1")
	}
	if _, err := cfg.DefaultRetentionPolicy(); err != nil {
		problems = append(problems, err.Error())
	}
	for _, item := range []struct{ name, value string }{{"--nfs-server", cfg.NFSServer}, {"--nfs-path", cfg.NFSPath}, {"--nfs-csi-driver", cfg.NFSCSIDriver}, {"--restic-secret-namespace", cfg.ResticSecretNamespace}, {"--restic-secret-name", cfg.ResticSecretName}, {"--restic-secret-key", cfg.ResticSecretKey}, {"--restic-image", cfg.ResticImage}} {
		if item.value == "" {
			problems = append(problems, item.name+" is required")
		}
	}
	if cfg.Mode == ModeNormal && cfg.DefaultSnapshotClass == "" {
		problems = append(problems, "--default-snapshot-class is required")
	}
	if cfg.ResticImage != "" && !validImage(cfg.ResticImage) {
		problems = append(problems, "--restic-image must be a digest, semantic version tag, or "+localMinikubeImage)
	}
	switch cfg.LogLevel {
	case "debug", "info", "warn", "error":
	default:
		problems = append(problems, "--log-level must be debug, info, warn, or error")
	}
	if len(problems) > 0 {
		return fmt.Errorf("invalid configuration: %s", strings.Join(problems, "; "))
	}
	return nil
}

func validImage(image string) bool {
	if image == localMinikubeImage {
		return true
	}
	if name, digest, ok := strings.Cut(image, "@sha256:"); ok {
		return validImageName(name) && len(digest) == 64 && strings.Trim(digest, "0123456789abcdef") == "" && !strings.Contains(digest, "@")
	}
	if strings.Contains(image, "@") {
		return false
	}
	lastSlash := strings.LastIndex(image, "/")
	name := image[lastSlash+1:]
	tag := strings.LastIndex(name, ":")
	if tag < 1 || !validImageName(image[:lastSlash+1]+name[:tag]) {
		return false
	}
	return semanticVersionTag.MatchString(name[tag+1:])
}

func validImageName(name string) bool {
	if name == "" || strings.ContainsAny(name, "@ \t\n") {
		return false
	}
	for _, component := range strings.Split(name, "/") {
		if component == "" {
			return false
		}
	}
	return true
}
func (cfg Config) DefaultRetentionPolicy() (run.RetentionPolicy, error) {
	return run.NewRetentionPolicy(cfg.DefaultKeepDaily, cfg.DefaultKeepWeekly)
}
func (cfg Config) ResolveRetentionPolicy(a map[string]string) (run.RetentionPolicy, error) {
	d, w := cfg.DefaultKeepDaily, cfg.DefaultKeepWeekly
	var err error
	if v, ok := a[run.AnnotationRetentionKeepDaily]; ok {
		d, err = strictNonNegative(v)
		if err != nil {
			return run.RetentionPolicy{}, fmt.Errorf("%s must be a non-negative integer", run.AnnotationRetentionKeepDaily)
		}
	}
	if v, ok := a[run.AnnotationRetentionKeepWeekly]; ok {
		w, err = strictNonNegative(v)
		if err != nil {
			return run.RetentionPolicy{}, fmt.Errorf("%s must be a non-negative integer", run.AnnotationRetentionKeepWeekly)
		}
	}
	return run.NewRetentionPolicy(d, w)
}

func strictNonNegative(value string) (int, error) {
	value = strings.TrimSpace(value)
	if value == "" || strings.ContainsAny(value, "+-") {
		return 0, fmt.Errorf("not a non-negative integer")
	}
	number, err := strconv.Atoi(value)
	if err != nil || number < 0 {
		return 0, fmt.Errorf("not a non-negative integer")
	}
	return number, nil
}
func RestoreSnapshotOverride(a map[string]string) (string, error) {
	v, ok := a[run.AnnotationRestoreSnapshot]
	if !ok {
		return "", nil
	}
	if err := run.ValidateSnapshotID(v); err != nil {
		return "", fmt.Errorf("restore snapshot override: %w", err)
	}
	return v, nil
}
func Usage() string {
	var b strings.Builder
	var cfg Config
	f := newFlagSet(&cfg, &b)
	f.PrintDefaults()
	return b.String()
}

func (cfg *Config) RegisterBackupPolicyFlags(f *flag.FlagSet) {
	f.StringVar(&cfg.Namespace, "namespace", "", "Namespace containing PVCs; empty scans all namespaces.")
	f.StringVar(&cfg.ClusterName, "cluster-name", "kubernetes", "Cluster name.")
	f.DurationVar(&cfg.BackupInterval, "backup-interval", 0, "Backup interval.")
	f.DurationVar(&cfg.VerificationInterval, "verification-interval", 0, "Verification interval (zero disables).")
	f.DurationVar(&cfg.PruneInterval, "prune-interval", 0, "Prune interval.")
	f.DurationVar(&cfg.WorkerActiveDeadline, "worker-active-deadline", 0, "Worker deadline.")
}

func newFlagSet(cfg *Config, output io.Writer) *flag.FlagSet {
	f := flag.NewFlagSet("backup-orchestrator", flag.ContinueOnError)
	f.SetOutput(output)
	cfg.RegisterBackupPolicyFlags(f)
	f.StringVar(&cfg.ResticSecretNamespace, "restic-secret-namespace", "", "Source password Secret namespace.")
	f.StringVar(&cfg.NFSServer, "nfs-server", "", "NFS server.")
	f.StringVar(&cfg.NFSPath, "nfs-path", "", "NFS export.")
	f.StringVar(&cfg.NFSSubpath, "nfs-subpath", "", "Optional NFS subpath.")
	f.StringVar(&cfg.NFSCSIDriver, "nfs-csi-driver", "nfs.csi.k8s.io", "NFS CSI driver.")
	f.StringVar(&cfg.DefaultSnapshotClass, "default-snapshot-class", "rook-ceph-block", "Default VolumeSnapshotClass.")
	f.StringVar(&cfg.ResticSecretName, "restic-secret-name", "restic-repository-password", "Source password Secret.")
	f.StringVar(&cfg.ResticSecretKey, "restic-secret-key", "password", "Source password key.")
	f.StringVar(&cfg.ResticImage, "restic-image", "", "Immutable combined worker image.")
	f.IntVar(&cfg.DefaultKeepDaily, "default-keep-daily", 7, "Daily retention.")
	f.IntVar(&cfg.DefaultKeepWeekly, "default-keep-weekly", 4, "Weekly retention.")
	f.IntVar(&cfg.MaxWorkers, "max-workers", DefaultMaxWorkers, "Maximum active workers and inspections.")
	f.BoolVar(&cfg.RecordBackupProblems, "record-backup-problems", false, "Record unresolved normal backup failures on source PVCs.")
	f.BoolFunc("restore-only", "Run restore-only mode.", func(string) error {
		if cfg.Mode == ModeCleanup {
			return fmt.Errorf("--restore-only cannot be combined with --cleanup-managed-resources")
		}
		cfg.Mode = ModeRestoreOnly
		return nil
	})
	f.BoolFunc("cleanup-managed-resources", "Delete managed Kubernetes resources.", func(string) error {
		if cfg.Mode == ModeRestoreOnly {
			return fmt.Errorf("--cleanup-managed-resources cannot be combined with --restore-only")
		}
		cfg.Mode = ModeCleanup
		return nil
	})
	f.StringVar(&cfg.LogLevel, "log-level", "info", "Log level.")
	return f
}
func trim(c *Config) {
	c.Namespace = strings.TrimSpace(c.Namespace)
	c.ResticSecretNamespace = strings.TrimSpace(c.ResticSecretNamespace)
	c.NFSServer = strings.TrimSpace(c.NFSServer)
	c.NFSPath = strings.TrimSpace(c.NFSPath)
	c.NFSSubpath = strings.TrimSpace(c.NFSSubpath)
	c.NFSCSIDriver = strings.TrimSpace(c.NFSCSIDriver)
	c.DefaultSnapshotClass = strings.TrimSpace(c.DefaultSnapshotClass)
	c.ResticSecretName = strings.TrimSpace(c.ResticSecretName)
	c.ResticSecretKey = strings.TrimSpace(c.ResticSecretKey)
	c.ResticImage = strings.TrimSpace(c.ResticImage)
	c.ClusterName = strings.TrimSpace(c.ClusterName)
	c.LogLevel = strings.TrimSpace(c.LogLevel)
}
