package repository

import (
	"fmt"
	"regexp"
	"strings"
)

const (
	MaxScopeLength     = 63
	MaxNamespaceLength = 63
	MaxPVCNameLength   = 253
)

var (
	dnsLabelPattern     = regexp.MustCompile(`^[a-z0-9](?:[-a-z0-9]*[a-z0-9])?$`)
	dnsSubdomainPattern = regexp.MustCompile(`^[a-z0-9](?:[-a-z0-9.]*[a-z0-9])?$`)
)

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
