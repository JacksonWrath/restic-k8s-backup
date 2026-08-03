package repository

import (
	"fmt"
	"strings"
)

const SnapshotIdentityTag = "restic-k8s-backup:v1"

func SnapshotTags(source Source, pipelineID string) ([]string, error) {
	tags, err := SnapshotSourceTags(source)
	if err != nil {
		return nil, err
	}
	if err := ValidatePipelineID(pipelineID); err != nil {
		return nil, err
	}
	tags = append(tags,
		"pipeline:"+pipelineID,
	)
	return tags, nil
}

func SnapshotSourceTags(source Source) ([]string, error) {
	if err := source.Validate(); err != nil {
		return nil, err
	}
	tags := []string{
		SnapshotIdentityTag,
		"scope:" + string(source.Scope),
		"namespace:" + source.Namespace,
		"pvc:" + source.PVC,
	}
	for _, tag := range tags {
		if len(tag) > MaxSnapshotTagLength {
			return nil, fmt.Errorf("snapshot tag exceeds %d bytes", MaxSnapshotTagLength)
		}
	}
	return tags, nil
}

func ValidateSnapshotTags(tags []string, source Source, pipelineID string) error {
	expected, err := SnapshotTags(source, pipelineID)
	if err != nil {
		return err
	}
	counts := make(map[string]int, len(expected))
	for _, tag := range tags {
		if len(tag) > MaxSnapshotTagLength {
			return fmt.Errorf("snapshot tag exceeds %d bytes", MaxSnapshotTagLength)
		}
		if isMachineTag(tag) {
			counts[tag]++
		}
	}
	for _, tag := range expected {
		if counts[tag] != 1 {
			return fmt.Errorf("expected exactly one snapshot tag %q, found %d", tag, counts[tag])
		}
	}
	for tag, count := range counts {
		if count != 0 && !contains(expected, tag) {
			return fmt.Errorf("contradictory machine snapshot tag %q", tag)
		}
	}
	return nil
}

func ValidateRetentionSnapshotTags(tags []string, source Source) error {
	expected, err := SnapshotSourceTags(source)
	if err != nil {
		return err
	}
	counts := make(map[string]int, len(expected))
	pipelineCount := 0
	for _, tag := range tags {
		if len(tag) > MaxSnapshotTagLength {
			return fmt.Errorf("snapshot tag exceeds %d bytes", MaxSnapshotTagLength)
		}
		if strings.HasPrefix(tag, "pipeline:") {
			pipelineCount++
			if err := ValidatePipelineID(strings.TrimPrefix(tag, "pipeline:")); err != nil {
				return fmt.Errorf("invalid typed retention snapshot pipeline tag %q: %w", tag, err)
			}
		}
		if isMachineTag(tag) {
			counts[tag]++
		}
	}
	for _, tag := range expected {
		if counts[tag] != 1 {
			return fmt.Errorf("expected exactly one snapshot tag %q, found %d", tag, counts[tag])
		}
	}
	if pipelineCount != 1 {
		return fmt.Errorf("expected exactly one typed pipeline snapshot tag, found %d", pipelineCount)
	}
	for tag, count := range counts {
		if count == 0 || contains(expected, tag) || strings.HasPrefix(tag, "pipeline:") {
			continue
		}
		return fmt.Errorf("contradictory machine snapshot tag %q", tag)
	}
	return nil
}

func isMachineTag(tag string) bool {
	if tag == SnapshotIdentityTag || strings.HasPrefix(tag, "restic-k8s-backup:") {
		return true
	}
	for _, prefix := range []string{"scope:", "namespace:", "pvc:", "pipeline:"} {
		if strings.HasPrefix(tag, prefix) {
			return true
		}
	}
	return false
}

func contains(values []string, target string) bool {
	for _, value := range values {
		if value == target {
			return true
		}
	}
	return false
}
