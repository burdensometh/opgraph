package model

import (
	"errors"
	"fmt"
	"strings"
)

// DefaultTenant is the boundary used by callers that do not present a tenant
// identity. It preserves the original single-tenant on-disk layout and the
// historical engine/HTTP call surface.
const DefaultTenant = "default"

// ErrCrossTenant is returned when an operation references a run, binding,
// receipt or attempt that belongs to a different tenant. It must be raised
// before any observable effect (filesystem mutation, journal append, state
// transition).
var ErrCrossTenant = errors.New("cross-tenant reference rejected")

// ErrInvalidTenant is returned when a supplied tenant identifier cannot be
// used as a tenant boundary key.
var ErrInvalidTenant = errors.New("invalid tenant identifier")

// NormalizeTenant trims and canonicalizes a tenant identifier. Empty input
// resolves to the default tenant so legacy callers keep working.
func NormalizeTenant(tenant string) string {
	tenant = strings.TrimSpace(tenant)
	if tenant == "" {
		return DefaultTenant
	}
	return tenant
}

// ValidateTenant enforces a safe, unambiguous tenant key. The on-disk segment
// is additionally sanitized, but rejecting separators and traversal up front
// keeps every storage scope a strict sub-tree.
func ValidateTenant(tenant string) error {
	t := strings.TrimSpace(tenant)
	if t == "" {
		return nil // normalized to DefaultTenant
	}
	if len(t) > 64 {
		return fmt.Errorf("%w: tenant id longer than 64 characters", ErrInvalidTenant)
	}
	if t == "." || t == ".." {
		return fmt.Errorf("%w: %q", ErrInvalidTenant, tenant)
	}
	for _, r := range t {
		switch {
		case r >= 'a' && r <= 'z', r >= 'A' && r <= 'Z', r >= '0' && r <= '9':
		case r == '-' || r == '_' || r == '.' || r == ':' || r == '@':
		default:
			return fmt.Errorf("%w: %q contains unsupported character %q", ErrInvalidTenant, tenant, r)
		}
	}
	return nil
}

// SameTenant reports whether two tenant labels denote the same boundary.
// Empty labels are treated as the default tenant.
func SameTenant(a, b string) bool {
	return NormalizeTenant(a) == NormalizeTenant(b)
}
