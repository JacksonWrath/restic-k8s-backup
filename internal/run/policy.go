package run

import "fmt"

// RetentionPolicy is the fully resolved per-PVC policy. Configuration owns
// resolving defaults and overrides; Restic workers only apply this value.
type RetentionPolicy struct {
	KeepDaily  int
	KeepWeekly int
}

func NewRetentionPolicy(keepDaily, keepWeekly int) (RetentionPolicy, error) {
	policy := RetentionPolicy{KeepDaily: keepDaily, KeepWeekly: keepWeekly}
	if err := policy.Validate(); err != nil {
		return RetentionPolicy{}, err
	}
	return policy, nil
}

func (policy RetentionPolicy) Validate() error {
	if policy.KeepDaily < 0 || policy.KeepWeekly < 0 {
		return fmt.Errorf("retention policy values must be non-negative")
	}
	if policy.KeepDaily == 0 && policy.KeepWeekly == 0 {
		return fmt.Errorf("retention policy must keep daily or weekly snapshots")
	}
	return nil
}
