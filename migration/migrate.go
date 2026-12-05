// Package migration is the public, high-level entry point for the reentrant
// v1 -> v2 migration. The implementation lives beside the real v1 codec in
// package recovery (recovery.V1Migrator); this package re-exports its API so
// callers can import a dedicated migration concern without depending on the
// journal package's internals.
//
// The migration rebuilds hash-chained event order from legacy v1 JSONL records,
// registers bindings for artifacts whose ownership is provable from the
// records plus the on-disk resource digest, and parks every unprovable
// resource in the pending-ownership queue. It is safe to re-run after
// interruption or over a mixed v1/v2 tail: committed facts are deduplicated by
// stable provenance keys and never duplicated or rewritten.
package migration

import (
	"context"

	"opgraph/artifacts"
	"opgraph/recovery"
)

// Config configures a migration. See recovery.V1MigrationConfig for details.
type Config = recovery.V1MigrationConfig

// Migrator runs reentrant migrations.
type Migrator = recovery.V1Migrator

// Report is the result of one migration invocation.
type Report = recovery.V1MigrationReport

// RunReport is the per-run migration result.
type RunReport = recovery.V1RunReport

// BindingReport describes one proven-and-bound artifact.
type BindingReport = recovery.V1BindingReport

// Totals aggregates a report.
type Totals = recovery.V1MigrationTotals

// PendingArtifact is a resource claim awaiting ownership resolution.
type PendingArtifact = artifacts.PendingArtifact

// Sentinel errors.
var (
	ErrSource             = recovery.ErrMigrationSource
	ErrConflict           = recovery.ErrMigrationConflict
	ErrMixedTail          = recovery.ErrMigrationMixedTail
	ErrDefinitionConflict = recovery.ErrDefinitionConflict
)

// New builds a Migrator from config.
func New(cfg Config) (*Migrator, error) {
	return recovery.NewV1Migrator(cfg)
}

// Migrate migrates a legacy v1 JSONL file or directory tree into
// root/state and root/artifacts.
func Migrate(ctx context.Context, root, legacyPath string) (*Report, error) {
	return recovery.MigrateV1(ctx, root, legacyPath)
}
