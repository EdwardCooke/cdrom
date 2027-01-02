package database

import (
	"fmt"
	"log/slog"
	"strconv"
	"strings"
	"time"

	gormsqlite "github.com/glebarez/sqlite" // pure-Go driver: no cgo, builds on Windows and Linux
	"gorm.io/driver/postgres"
	"gorm.io/gorm"
	gormlogger "gorm.io/gorm/logger"

	"cdrom/internal/models"
)

// Backend selects the storage engine.
type Backend string

const (
	BackendSQLite   Backend = "sqlite"
	BackendPostgres Backend = "postgres"
)

// ANTI-BUSY MEASURES (SQLite only; established 2026-11-14 after the
// e2e SQLITE_BUSY flake family — a singular writer blowing past the
// driver's default-zero busy tolerance at a peak-overlap):
//
//   - sqliteBusyTimeoutMillis — baked into the DSN so a writer meeting the
//     database-wide lock WAITS briefly instead of failing instantly;
//   - sqliteMaxOpenConns — caps the pool, because SQLite SERIALIZES all
//     writers on one lock: beyond a handful of queued writers you buy only
//     SQLITE_BUSY odds, not speed. Reads (the mesh's constant polling)
//     tolerate the queue.
const (
	sqliteBusyTimeoutMillis = 5000
	sqliteMaxOpenConns      = 8
)

// Config describes how to reach the storage backend.
type Config struct {
	Backend Backend
	// SQLitePath is the file path for the SQLite database (used when
	// Backend == BackendSQLite). ":memory:" is supported for tests.
	// SQLitePath must be set for the sqlite backend.
	//
	// DSN CONTRACT: the value may carry the driver's own options
	// (query-string form, e.g. "db.sqlite?_pragma=busy_timeout=10000&_pragma=
	// journal_mode=wal"). When it does, it is honored VERBATIM — the caller
	// owns the posture (the e2e harness relies on this to arm WAL + a 10 s
	// busy tolerance). Otherwise Open() appends a finite busy_timeout
	// backstop itself (ANTI-BUSY measures below).
	SQLitePath string
	// PostgresDSN is the connection string for PostgreSQL (used when
	// Backend == BackendPostgres), e.g.
	// "host=... user=... password=... dbname=... sslmode=...".
	// PostgresDSN must be set for the postgres backend.
	PostgresDSN string
}

// Validate checks that the configuration is complete for the selected backend.
func (c Config) Validate() error {
	switch c.Backend {
	case BackendSQLite:
		if c.SQLitePath == "" {
			return fmt.Errorf("database: sqlite backend requires SQLitePath")
		}
	case BackendPostgres:
		if c.PostgresDSN == "" {
			return fmt.Errorf("database: postgres backend requires PostgresDSN")
		}
	default:
		return fmt.Errorf("database: unknown backend %q", c.Backend)
	}
	return nil
}

// Open connects to the configured storage backend.
func Open(cfg Config, logger *slog.Logger) (*gorm.DB, error) {
	if err := cfg.Validate(); err != nil {
		return nil, err
	}

	var (
		db  *gorm.DB
		err error
	)
	// TIMESTAMP STANDARD (2026-11-05): every time value written to the
	// database is UTC. Explicit writers use time.Now().UTC() / ts.AsTime()
	// (both UTC); GORM's AUTOTIMESTAMP callbacks (createdAt/updatedAt/
	// deletedAt) honor Config.NowFunc, which DEFAULTS TO time.Now().LOCAL()
	// — the historic source of mixed-zone encodings in the sqlite file. Pin
	// it to UTC so the storage encoding is uniform regardless of the
	// process timezone. Why it matters: the pure-Go sqlite driver
	// (modernc.org/sqlite via glebarez) compares DATETIME operands
	// LEXICALLY, and mixing encoded zones ("2026-11-05 04:00:00Z" vs
	// "2026-11-04 21:00:00-07:00") yields WRONG ORDERINGS for past bounds —
	// the flipped audit/prune predicates behind the five "pre-existing"
	// test failures. Postgres is unaffected (canonical timestamptz), but
	// the standard is backend-neutral by construction. Companion rule:
	// SQL time-range BOUNDS must be bound in the STORAGE ZONE (UTC) — see
	// the .UTC()-annotated Where clauses in server.go.
	gormCfg := gormConfig(logger)
	gormCfg.NowFunc = func() time.Time { return time.Now().UTC() }
	switch cfg.Backend {
	case BackendSQLite:
		// Finite busy tolerance: a writer meeting the database-wide lock
		// WAITS up to sqliteBusyTimeoutMillis instead of failing instantly.
		// Armed ONLY for pristine paths — a path that already speaks the
		// driver's option grammar is caller-owned and respected verbatim
		// (concatenating onto it corrupts the DSN; the e2e harness arms
		// its own, stronger posture this way).
		dsn := cfg.SQLitePath
		if !strings.Contains(dsn, "?") {
			dsn += "?_pragma=busy_timeout=" + strconv.Itoa(sqliteBusyTimeoutMillis)
		}
		db, err = gorm.Open(gormsqlite.Open(dsn), gormCfg)
	case BackendPostgres:
		db, err = gorm.Open(postgres.Open(cfg.PostgresDSN), gormCfg)
	}
	if err != nil {
		return nil, fmt.Errorf("database: open: %w", err)
	}
	if cfg.Backend == BackendSQLite {
		// Cap the pool: SQLite serializes writers on one lock, so extra
		// conns buy only contention (see the ANTI-BUSY note above).
		sqlDB, err := db.DB()
		if err != nil {
			return nil, fmt.Errorf("database: open: %w", err)
		}
		sqlDB.SetMaxOpenConns(sqliteMaxOpenConns)
	}
	logger.Info("database: connected", "backend", cfg.Backend)
	return db, nil
}

// Migrate applies the schema for all registered models (GORM AutoMigrate:
// creates missing tables and adds missing columns automatically), then the
// SUPPLEMENTAL OBJECTS AutoMigrate cannot express (indexes.go — notably the
// job_executions active-coordinate unique index, F-30.4 slice 3).
func Migrate(db *gorm.DB, logger *slog.Logger) error {
	if err := db.AutoMigrate(models.All()...); err != nil {
		return fmt.Errorf("database: migrate: %w", err)
	}
	if err := backfillPipelineNameKeys(db); err != nil {
		return fmt.Errorf("database: migrate: %w", err)
	}
	if err := dropLegacyPipelineNameIndex(db); err != nil {
		return fmt.Errorf("database: migrate: %w", err)
	}
	if err := backfillSourceCredentialNameKeys(db); err != nil {
		return fmt.Errorf("database: migrate: %w", err)
	}
	if err := dropLegacySourceCredentialNameIndex(db); err != nil {
		return fmt.Errorf("database: migrate: %w", err)
	}
	if err := backfillIDPUserUsernameKeys(db); err != nil {
		return fmt.Errorf("database: migrate: %w", err)
	}
	if err := dropLegacyIDPUserUsernameIndex(db); err != nil {
		return fmt.Errorf("database: migrate: %w", err)
	}
	if err := backfillUserRoleBindings(db); err != nil {
		return fmt.Errorf("database: migrate: %w", err)
	}
	if err := dropLegacyScimMappingEntryIndex(db); err != nil {
		return fmt.Errorf("database: migrate: %w", err)
	}
	if err := EnsureIndexes(db, logger); err != nil {
		return fmt.Errorf("database: migrate: %w", err)
	}
	logger.Info("database: schema migrated")
	return nil
}

// backfillPipelineNameKeys derives name_key from name for rows that predate
// the column (added with a ” default so SQLite could ALTER it in). Idempotent:
// only rows whose key is empty or stale are touched.
func backfillPipelineNameKeys(db *gorm.DB) error {
	var pipelines []models.Pipeline
	if err := db.Select("id", "name", "name_key").Find(&pipelines).Error; err != nil {
		return err
	}
	for _, pipeline := range pipelines {
		if want := models.NormalizePipelineName(pipeline.Name); pipeline.NameKey != want {
			if err := db.Model(&models.Pipeline{}).Where("id = ?", pipeline.ID).Update("name_key", want).Error; err != nil {
				return err
			}
		}
	}
	return nil
}

// dropLegacyPipelineNameIndex removes the pre-name_key UNIQUE index on
// pipelines.name (idx_pipelines_name, from the old `uniqueIndex` tag on
// Name). AutoMigrate never drops indexes that disappear from the struct, so
// without this the soft-deleted rows keep blocking a fresh create of the
// same display name — the live-name index on name_key is the authority now.
// Idempotent: DROP INDEX IF EXISTS on both backends.
func dropLegacyPipelineNameIndex(db *gorm.DB) error {
	return db.Exec("DROP INDEX IF EXISTS idx_pipelines_name").Error
}

// backfillSourceCredentialNameKeys derives name_key from name for rows that
// predate the column (added with a ” default so SQLite could ALTER it in).
// Idempotent: only rows whose key is empty or stale are touched.
func backfillSourceCredentialNameKeys(db *gorm.DB) error {
	var creds []models.SourceCredential
	if err := db.Select("id", "name", "name_key").Find(&creds).Error; err != nil {
		return err
	}
	for _, cred := range creds {
		if want := models.NormalizeSourceCredentialName(cred.Name); cred.NameKey != want {
			if err := db.Model(&models.SourceCredential{}).Where("id = ?", cred.ID).Update("name_key", want).Error; err != nil {
				return err
			}
		}
	}
	return nil
}

// dropLegacySourceCredentialNameIndex removes the pre-name_key UNIQUE index
// on source_credentials.name (idx_source_credentials_name, from the old
// `uniqueIndex` tag on Name). AutoMigrate never drops indexes that disappear
// from the struct, so without this the soft-deleted rows keep blocking a
// fresh create of the same display name — the live-name index on name_key is
// the authority now. Idempotent: DROP INDEX IF EXISTS on both backends.
func dropLegacySourceCredentialNameIndex(db *gorm.DB) error {
	return db.Exec("DROP INDEX IF EXISTS idx_source_credentials_name").Error
}

// backfillIDPUserUsernameKeys derives username_key from username for rows
// that predate the column (added with a ” default so SQLite could ALTER it
// in). Idempotent: only rows whose key is empty or stale are touched.
func backfillIDPUserUsernameKeys(db *gorm.DB) error {
	var users []models.IDPUser
	if err := db.Select("id", "username", "username_key").Find(&users).Error; err != nil {
		return err
	}
	for _, user := range users {
		if want := strings.ToLower(strings.TrimSpace(user.Username)); user.UsernameKey != want {
			if err := db.Model(&models.IDPUser{}).Where("id = ?", user.ID).Update("username_key", want).Error; err != nil {
				return err
			}
		}
	}
	return nil
}

// dropLegacyIDPUserUsernameIndex removes the pre-username_key UNIQUE index
// on id_p_users.username (idx_id_p_users_username, from the old `uniqueIndex`
// tag on Username). AutoMigrate never drops indexes that disappear from the
// struct, so without this the tombstoned rows keep blocking a fresh create
// of the same username — the live-name index on username_key is the
// authority now. Idempotent: DROP INDEX IF EXISTS on both backends.
func dropLegacyIDPUserUsernameIndex(db *gorm.DB) error {
	return db.Exec("DROP INDEX IF EXISTS idx_id_p_users_username").Error
}

// dropLegacyScimMappingEntryIndex removes the pre-multi-target UNIQUE index
// on scim_mapping_entries(mapping_group_id, group_name) — the old
// one-target-per-group shape — and ensures the current triple index
// (mapping_group_id, group_name, target) exists. AutoMigrate only creates
// indexes on fresh tables, so an upgraded database needs the explicit
// CREATE (the old index shared the new one's name, so a plain drop would
// have left no unique index at all). Idempotent on both backends.
func dropLegacyScimMappingEntryIndex(db *gorm.DB) error {
	if err := db.Exec("DROP INDEX IF EXISTS uk_scim_mapping_entry").Error; err != nil {
		return err
	}
	return db.Exec("CREATE UNIQUE INDEX IF NOT EXISTS uk_scim_mapping_pair ON scim_mapping_entries(mapping_group_id, group_name, target)").Error
}

// backfillUserRoleBindings migrates user roles from the legacy IDPUser.Roles
// JSON column into RoleBinding rows (principal_kind "user", principal_id =
// the user's numeric id, origin "manual", unscoped) — the single source of
// truth going forward. Legacy username-keyed bindings (the pre-numeric-id
// spelling) are remapped onto the numeric id, preserving origin and scope.
// Idempotent: a role already bound (either spelling) is not duplicated, and
// the Roles column is left in place (hydrated from bindings on read).
func backfillUserRoleBindings(db *gorm.DB) error {
	var users []models.IDPUser
	if err := db.Select("id", "username", "roles").Find(&users).Error; err != nil {
		return err
	}
	for _, user := range users {
		numID := strconv.FormatUint(uint64(user.ID), 10)
		// Remap legacy username-keyed bindings onto the numeric id.
		if err := db.Model(&models.RoleBinding{}).
			Where("principal_kind = ? AND principal_id = ?", "user", user.Username).
			Update("principal_id", numID).Error; err != nil {
			return err
		}
		// Seed manual bindings from the legacy Roles column.
		for _, role := range user.Roles {
			if role == "" {
				continue
			}
			var count int64
			if err := db.Model(&models.RoleBinding{}).
				Where("principal_kind = ? AND principal_id = ? AND role_name = ? AND origin = ?",
					"user", numID, role, "manual").Count(&count).Error; err != nil {
				return err
			}
			if count == 0 {
				if err := db.Create(&models.RoleBinding{
					PrincipalKind: "user",
					PrincipalID:   numID,
					RoleName:      role,
					Origin:        "manual",
				}).Error; err != nil {
					return err
				}
			}
		}
	}
	return nil
}

// Close closes the underlying database connection pool.
func Close(db *gorm.DB) error {
	sqlDB, err := db.DB()
	if err != nil {
		return fmt.Errorf("database: close: %w", err)
	}
	return sqlDB.Close()
}

func gormConfig(logger *slog.Logger) *gorm.Config {
	cfg := &gorm.Config{}
	if logger != nil {
		loggerConfig := gormlogger.Config{IgnoreRecordNotFoundError: true}

		cfg.Logger = gormlogger.NewSlogLogger(logger, loggerConfig)
	}
	return cfg
}
