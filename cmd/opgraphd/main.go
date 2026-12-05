package main

import (
	"context"
	"encoding/json"
	"flag"
	"log"
	"log/slog"
	"net/http"
	"os"
	"path/filepath"
	"time"

	"opgraph/api"
	"opgraph/artifacts"
	"opgraph/attempts"
	"opgraph/recovery"
	"opgraph/scheduler"
)

func main() {
	var addr string
	var dataDir string
	var migrateV1 string
	var migrateDefDir string
	var migrateOrphans bool
	var migrateStrict bool
	flag.StringVar(&addr, "listen", "127.0.0.1:8084", "HTTP listen address")
	flag.StringVar(&dataDir, "data", "./var", "durable state and isolated resource directory")
	flag.StringVar(&migrateV1, "migrate-v1", "", "migrate a legacy v1 JSONL file or directory into -data and exit")
	flag.StringVar(&migrateDefDir, "migrate-definitions-dir", "", "directory of <run-id>.json workflow definitions for the migration")
	flag.BoolVar(&migrateOrphans, "migrate-scan-orphans", false, "queue resource files without a provable owner as pending")
	flag.BoolVar(&migrateStrict, "migrate-strict-digest", false, "require exact digest equality instead of accepting legacy digest prefixes")
	flag.Parse()

	if migrateV1 != "" {
		// Keep stdout reserved for the JSON migration report; diagnostics go
		// to stderr so the report can be piped and parsed.
		migLogger := slog.New(slog.NewJSONHandler(os.Stderr, nil))
		runMigration(dataDir, migrateV1, migrateDefDir, migrateOrphans, migrateStrict, migLogger)
		return
	}
	logger := slog.New(slog.NewJSONHandler(os.Stdout, nil))

	engine, err := scheduler.Open(dataDir, nil)
	if err != nil {
		log.Fatal(err)
	}
	server := &http.Server{Addr: addr, Handler: api.New(engine, logger).Handler(), ReadHeaderTimeout: 5 * time.Second, IdleTimeout: 60 * time.Second}
	logger.Info("opgraph listening", "address", addr, "data_dir", dataDir)
	if err := server.ListenAndServe(); err != nil && err != http.ErrServerClosed {
		log.Fatal(err)
	}
}

// runMigration executes the reentrant v1 migration once and prints the report.
// It builds the same on-disk layout scheduler.Open uses, including attempt
// receipt restoration, so migrated runs can resume immediately in the server.
func runMigration(dataDir, legacyPath, defDir string, scanOrphans, strictDigest bool, logger *slog.Logger) {
	journal, err := recovery.NewJournal(dataDir + "/state")
	if err != nil {
		log.Fatal(err)
	}
	store, err := artifacts.New(filepath.Join(dataDir, "artifacts"))
	if err != nil {
		log.Fatal(err)
	}
	executor, err := attempts.NewExecutor(dataDir+"/attempts", store, attempts.NoFaults{})
	if err != nil {
		log.Fatal(err)
	}
	migrator, err := recovery.NewV1Migrator(recovery.V1MigrationConfig{
		Root:          dataDir,
		Journal:       journal,
		Artifacts:     store,
		Receipts:      executor,
		DefinitionDir: defDir,
		ScanOrphans:   scanOrphans,
		StrictDigest:  strictDigest,
	})
	if err != nil {
		log.Fatal(err)
	}
	report, err := migrator.MigratePath(context.Background(), legacyPath)
	if report != nil {
		enc := json.NewEncoder(os.Stdout)
		enc.SetIndent("", "  ")
		if encErr := enc.Encode(report); encErr != nil {
			logger.Error("encode migration report", "error", encErr)
		}
	}
	if err != nil {
		logger.Error("v1 migration failed (re-run is safe and reentrant)", "error", err)
		os.Exit(1)
	}
	logger.Info("v1 migration complete", "source", legacyPath, "runs", report.Totals.Runs,
		"events_appended", report.Totals.EventsAppended, "bindings", report.Totals.Bindings, "pending", report.Totals.Pending)
}
