// Package database — supplemental schema objects (F-30.4 slice 3).
//
// GORM's AutoMigrate expresses indexes through struct tags, which cannot
// express a PARTIAL (filtered) index. The load-bearing invariant of the
// agent/worker topology (F-30.4) needs exactly that: at most ONE ACTIVE
// (status = running) execution per (job_id, agent_name, attempt) coordinate.
// Terminal rows are HISTORY (a rerun RESETS the attempt to 1 and starts a
// fresh execution against the same coordinate — the old terminal row must
// not collide), so the index covers active rows only.
package database

import (
	"fmt"
	"log/slog"

	"gorm.io/gorm"
)

// Index names. Deliberately the SAME name on both backends so
// dumps/exhibits read uniformly.
const (
	jobExecutionActiveIndexName = "uk_job_execution_active_coordinate"
	// uk_job_definition_live_identity enforces the LIVE (non-deleted)
	// uniqueness of (pipeline_id, key) on job_definitions (F-31 §1). Soft
	// DELETEs (gorm.Model) would otherwise ghost the key: a re-save of the
	// same key colliding with the tombstone. The filter encodes the
	// liveness (expression-column form on SQLite, WHERE clause on
	// PostgreSQL) — the same house precedent as the active-coordinate index.
	jobDefinitionIdentityIndexName = "uk_job_definition_live_identity"
	// uk_pipeline_live_name_key enforces the LIVE (non-deleted) uniqueness of
	// pipelines.name_key (the canonical lowercase identity). Soft DELETEs
	// would otherwise ghost the key: a fresh create of the same name (any
	// casing) colliding with the tombstone. Same liveness-filter precedent
	// as the job-definition index.
	pipelineLiveNameKeyIndexName = "uk_pipeline_live_name_key"
	// uk_source_credential_live_name_key enforces the LIVE (non-deleted)
	// uniqueness of source_credentials.name_key (the canonical lowercase
	// identity). Soft DELETEs would otherwise ghost the key: a fresh create
	// of the same name (any casing) colliding with the tombstone. Same
	// liveness-filter precedent as the pipeline index.
	sourceCredentialLiveNameKeyIndexName = "uk_source_credential_live_name_key"
	// uk_idp_user_live_username_key enforces the LIVE (non-tombstoned)
	// uniqueness of id_p_users.username_key. The tombstone is an explicit
	// DeletedAt column (not gorm.Model's soft delete), so the filter is
	// `deleted_at IS NULL` on both backends.
	idpUserLiveUsernameKeyIndexName = "uk_idp_user_live_username_key"
)

// EnsureIndexes creates the schema objects AutoMigrate cannot express.
// Idempotent (IF NOT EXISTS on both backends). Called from Migrate after
// AutoMigrate so the tables/columns it relies on exist.
//
// The job_executions active-coordinate index (F-30.4 slice 3):
//
//	postgresql: a true partial unique index
//	    CREATE UNIQUE INDEX ... ON job_executions (job_id, agent_name, attempt)
//	    WHERE status = 'running'
//	sqlite:     SQLite has no partial indexes, so the FILTER is encoded in an
//	    EXPRESSION COLUMN: the leading term is 0 for active rows and the row's
//	    own id otherwise — two active rows with the same coordinate collide
//	    (tuple (0, job, agent, attempt)), while any mix involving a terminal
//	    row differs in the leading term (term = id ≥ 1, unique per row) and
//	    never collides. Semantically identical to the partial index.
//
// Enforcement: a violating INSERT raises a constraint error; the
// StartJobExecution handler translates it into a routine decline
// (Started:false) — the same shape as the duplicate-episode guard's decline,
// which is the COMMON path (the guard counts first; the index is the
// DEFENSE-IN-DEPTH edge for two racers that both count zero).
func EnsureIndexes(db *gorm.DB, logger *slog.Logger) error {
	statements, ok := supplementalStatements(db)
	if !ok {
		// Unknown dialect: do not fail the boot over a defense-in-depth
		// object (the episode guard still holds); log loudly.
		logger.Warn("database: unrecognized dialect; skipping supplemental indexes", "dialect", db.Dialector.Name())
		return nil
	}
	for _, stmt := range statements {
		if err := db.Exec(stmt).Error; err != nil {
			return fmt.Errorf("database: ensure indexes: %w", err)
		}
	}
	logger.Info("database: supplemental indexes ensured", "indexes", []string{jobExecutionActiveIndexName, jobDefinitionIdentityIndexName, pipelineLiveNameKeyIndexName, sourceCredentialLiveNameKeyIndexName, idpUserLiveUsernameKeyIndexName})
	return nil
}

// supplementalStatements renders the dialect's supplemental index statements.
func supplementalStatements(db *gorm.DB) (stmts []string, ok bool) {
	switch db.Dialector.Name() {
	case "postgres":
		return []string{
			fmt.Sprintf(
				"CREATE UNIQUE INDEX IF NOT EXISTS %s ON job_executions (job_id, agent_name, attempt) WHERE status = 'running'",
				jobExecutionActiveIndexName),
			fmt.Sprintf(
				"CREATE UNIQUE INDEX IF NOT EXISTS %s ON job_definitions (pipeline_id, key) WHERE deleted_at IS NULL",
				jobDefinitionIdentityIndexName),
			fmt.Sprintf(
				"CREATE UNIQUE INDEX IF NOT EXISTS %s ON pipelines (name_key) WHERE deleted_at IS NULL",
				pipelineLiveNameKeyIndexName),
			fmt.Sprintf(
				"CREATE UNIQUE INDEX IF NOT EXISTS %s ON source_credentials (name_key) WHERE deleted_at IS NULL",
				sourceCredentialLiveNameKeyIndexName),
			fmt.Sprintf(
				"CREATE UNIQUE INDEX IF NOT EXISTS %s ON id_p_users (username_key) WHERE deleted_at IS NULL",
				idpUserLiveUsernameKeyIndexName),
		}, true
	case "sqlite":
		return []string{
			fmt.Sprintf(
				"CREATE UNIQUE INDEX IF NOT EXISTS %s ON job_executions (CASE WHEN status = 'running' THEN 0 ELSE id END, job_id, agent_name, attempt)",
				jobExecutionActiveIndexName),
			fmt.Sprintf(
				"CREATE UNIQUE INDEX IF NOT EXISTS %s ON job_definitions (CASE WHEN deleted_at IS NULL THEN 0 ELSE id END, pipeline_id, key)",
				jobDefinitionIdentityIndexName),
			fmt.Sprintf(
				"CREATE UNIQUE INDEX IF NOT EXISTS %s ON pipelines (CASE WHEN deleted_at IS NULL THEN 0 ELSE id END, name_key)",
				pipelineLiveNameKeyIndexName),
			fmt.Sprintf(
				"CREATE UNIQUE INDEX IF NOT EXISTS %s ON source_credentials (CASE WHEN deleted_at IS NULL THEN 0 ELSE id END, name_key)",
				sourceCredentialLiveNameKeyIndexName),
			fmt.Sprintf(
				"CREATE UNIQUE INDEX IF NOT EXISTS %s ON id_p_users (CASE WHEN deleted_at IS NULL THEN 0 ELSE id END, username_key)",
				idpUserLiveUsernameKeyIndexName),
		}, true
	default:
		return nil, false
	}
}
