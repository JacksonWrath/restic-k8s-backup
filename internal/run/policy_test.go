package run

import "testing"

func TestRetentionPolicyValidation(t *testing.T) {
	t.Parallel()

	for _, policy := range []RetentionPolicy{{KeepDaily: 7, KeepWeekly: 4}, {KeepDaily: 1}, {KeepWeekly: 1}} {
		if err := policy.Validate(); err != nil {
			t.Errorf("Validate(%+v) error = %v", policy, err)
		}
	}
	for _, policy := range []RetentionPolicy{{}, {KeepDaily: -1, KeepWeekly: 1}, {KeepDaily: 1, KeepWeekly: -1}} {
		if err := policy.Validate(); err == nil {
			t.Errorf("Validate(%+v) unexpectedly succeeded", policy)
		}
	}
}
