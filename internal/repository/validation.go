package repository

import (
	"fmt"
	"regexp"
	"strings"
	"time"
	"unicode"
	"unicode/utf8"
)

const (
	MaxScopeLength          = 63
	MaxNamespaceLength      = 63
	MaxPVCNameLength        = 253
	MaxSnapshotTagLength    = 320
	MaxMaintenanceError     = 1024
	FullResticIDLength      = 64
	CanonicalPipelineIDSize = 43
)

var (
	dnsLabelPattern     = regexp.MustCompile(`^[a-z0-9](?:[-a-z0-9]*[a-z0-9])?$`)
	dnsSubdomainPattern = regexp.MustCompile(`^[a-z0-9](?:[-a-z0-9.]*[a-z0-9])?$`)
	pipelineIDPattern   = regexp.MustCompile(`^[0-9]{8}t[0-9]{6}\.[0-9]{9}z-[0-9a-f]{16}$`)
	fullResticIDPattern = regexp.MustCompile(`^[0-9a-f]{64}$`)
	sha256Pattern       = regexp.MustCompile(`^[0-9a-f]{64}$`)
	uuidPattern         = regexp.MustCompile(`^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$`)
)

type Scope string

func ParseScope(value string) (Scope, error) {
	if err := validateDNSLabel("repository scope", value, MaxScopeLength); err != nil {
		return "", err
	}
	return Scope(value), nil
}

func (s Scope) Validate() error {
	_, err := ParseScope(string(s))
	return err
}

type Source struct {
	Scope     Scope
	Namespace string
	PVC       string
}

func (s Source) Validate() error {
	if err := s.Scope.Validate(); err != nil {
		return err
	}
	if err := validateDNSLabel("namespace", s.Namespace, MaxNamespaceLength); err != nil {
		return err
	}
	if err := validateDNSSubdomain("PVC", s.PVC, MaxPVCNameLength); err != nil {
		return err
	}
	return nil
}

func validateDNSLabel(kind, value string, max int) error {
	if len(value) < 1 || len(value) > max || !dnsLabelPattern.MatchString(value) {
		return fmt.Errorf("%s must be a lowercase DNS-1123 label of 1-%d bytes", kind, max)
	}
	return nil
}

func validateDNSSubdomain(kind, value string, max int) error {
	if len(value) < 1 || len(value) > max || !dnsSubdomainPattern.MatchString(value) {
		return fmt.Errorf("%s must be a lowercase DNS-1123 subdomain of 1-%d bytes", kind, max)
	}
	for _, label := range strings.Split(value, ".") {
		if err := validateDNSLabel(kind+" label", label, 63); err != nil {
			return err
		}
	}
	return nil
}

func ValidatePipelineID(value string) error {
	if len(value) != CanonicalPipelineIDSize || !pipelineIDPattern.MatchString(value) {
		return fmt.Errorf("pipeline ID must use YYYYMMDDtHHMMSS.NNNNNNNNNz-<16 lowercase hex>")
	}
	return nil
}

func ValidateCommitID(value string) error {
	if err := ValidatePipelineID(value); err != nil {
		return fmt.Errorf("invalid commit ID: %w", err)
	}
	return nil
}

type MaintenanceID string

func ParseMaintenanceID(value string) (MaintenanceID, error) {
	if err := ValidatePipelineID(value); err != nil {
		return "", fmt.Errorf("invalid maintenance ID: %w", err)
	}
	return MaintenanceID(value), nil
}

func (id MaintenanceID) Validate() error {
	_, err := ParseMaintenanceID(string(id))
	return err
}

func ValidateRetentionAttempt(attempt int) error {
	if attempt != 1 && attempt != 2 {
		return fmt.Errorf("retention attempt must be 1 or 2")
	}
	return nil
}

func ValidateFullResticID(kind, value string) error {
	if len(value) != FullResticIDLength || !fullResticIDPattern.MatchString(value) {
		return fmt.Errorf("%s must be a full 64-character lowercase hexadecimal Restic ID", kind)
	}
	return nil
}

func validateSHA256(value string) error {
	if !sha256Pattern.MatchString(value) {
		return fmt.Errorf("SHA-256 must be 64 lowercase hexadecimal characters")
	}
	return nil
}

type Timestamp string

func (t Timestamp) Validate() error {
	value := string(t)
	parsed, err := time.Parse(time.RFC3339Nano, value)
	if err != nil || !strings.HasSuffix(value, "Z") || parsed.UTC().Format(time.RFC3339Nano) != value {
		return fmt.Errorf("timestamp %q must be canonical UTC RFC3339Nano ending in Z", value)
	}
	return nil
}

func validatePrintable(kind, value string, min, max int) error {
	if !utf8.ValidString(value) || len(value) < min || len(value) > max || strings.TrimSpace(value) != value {
		return fmt.Errorf("%s must be trimmed printable UTF-8 of %d-%d bytes", kind, min, max)
	}
	for _, r := range value {
		if unicode.IsControl(r) {
			return fmt.Errorf("%s must not contain control characters", kind)
		}
	}
	return nil
}

// ValidateBoundedError applies the public durable-result error-text contract.
func ValidateBoundedError(kind, value string) error {
	return validatePrintable(kind, value, 1, MaxMaintenanceError)
}

func validateOptionalPipelineID(value *string) error {
	if value == nil {
		return nil
	}
	return ValidatePipelineID(*value)
}

func validateJobUID(value string) error {
	if !uuidPattern.MatchString(value) {
		return fmt.Errorf("job UID must be a lowercase UUID")
	}
	return nil
}
