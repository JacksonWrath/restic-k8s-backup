package pipeline

import (
	"crypto/sha256"
	"encoding/hex"
	"strings"
)

const maxDNSLabelLength = 63

func ResourceName(prefix, sourcePVC, pipelineID string) string {
	suffix := shortHash(pipelineID)
	available := maxDNSLabelLength - len(prefix) - len(suffix) - 2
	if available < 1 {
		return trimDNSLabel(prefix, maxDNSLabelLength-len(suffix)-1) + "-" + suffix
	}
	source := trimDNSLabel(sourcePVC, available)
	return prefix + "-" + source + "-" + suffix
}

func trimDNSLabel(value string, maxLength int) string {
	value = strings.Trim(strings.ToLower(value), "-")
	if len(value) > maxLength {
		value = value[:maxLength]
	}
	return strings.TrimRight(value, "-")
}

func shortHash(value string) string {
	sum := sha256.Sum256([]byte(value))
	return hex.EncodeToString(sum[:6])
}
