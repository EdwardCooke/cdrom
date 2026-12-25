package database

import (
	"context"
	"log/slog"
	"os"
	"testing"

	dbpb "cdrom/internal/gen/cdrom/db/v1"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// TestPipelineNameCaseInsensitiveIdentity verifies the name_key identity:
// display casing is preserved, but uniqueness is case-insensitive among live
// pipelines, a soft-deleted pipeline frees its name, and a rename onto
// another live pipeline's name (any casing) is rejected.
func TestPipelineNameCaseInsensitiveIdentity(t *testing.T) {
	client := startServer(t)
	ctx := context.Background()

	created, err := client.CreatePipeline(ctx, &dbpb.CreatePipelineRequest{Name: "Build"})
	if err != nil {
		t.Fatalf("CreatePipeline(Build): %v", err)
	}
	if created.GetName() != "Build" {
		t.Errorf("created name = %q, want display casing preserved", created.GetName())
	}

	// Same name, different casing: AlreadyExists (friendly, not a raw index error).
	if _, err := client.CreatePipeline(ctx, &dbpb.CreatePipelineRequest{Name: "build"}); status.Code(err) != codes.AlreadyExists {
		t.Fatalf("CreatePipeline(build) code = %v, want AlreadyExists (err = %v)", status.Code(err), err)
	}
	// Whitespace-padded duplicate is the same identity.
	if _, err := client.CreatePipeline(ctx, &dbpb.CreatePipelineRequest{Name: "  BUILD  "}); status.Code(err) != codes.AlreadyExists {
		t.Fatalf("CreatePipeline('  BUILD  ') code = %v, want AlreadyExists", status.Code(err))
	}

	// A second pipeline, then rename it onto the first's name in any casing.
	other, err := client.CreatePipeline(ctx, &dbpb.CreatePipelineRequest{Name: "deploy"})
	if err != nil {
		t.Fatalf("CreatePipeline(deploy): %v", err)
	}
	if _, err := client.UpdatePipeline(ctx, &dbpb.UpdatePipelineRequest{Id: other.GetId(), Name: "BUILD"}); status.Code(err) != codes.AlreadyExists {
		t.Fatalf("UpdatePipeline(rename to BUILD) code = %v, want AlreadyExists", status.Code(err))
	}
	// Renaming to a fresh name keeps the new display casing.
	renamed, err := client.UpdatePipeline(ctx, &dbpb.UpdatePipelineRequest{Id: other.GetId(), Name: "Ship It"})
	if err != nil {
		t.Fatalf("UpdatePipeline(rename to Ship It): %v", err)
	}
	if renamed.GetName() != "Ship It" {
		t.Errorf("renamed name = %q, want display casing preserved", renamed.GetName())
	}

	// Delete the first pipeline: its name is free again, in any casing.
	if _, err := client.DeletePipeline(ctx, &dbpb.DeletePipelineRequest{Id: created.GetId()}); err != nil {
		t.Fatalf("DeletePipeline: %v", err)
	}
	fresh, err := client.CreatePipeline(ctx, &dbpb.CreatePipelineRequest{Name: "build"})
	if err != nil {
		t.Fatalf("CreatePipeline(build) after delete: %v", err)
	}
	if fresh.GetId() == created.GetId() {
		t.Errorf("fresh create reused id %d, want a new pipeline", fresh.GetId())
	}
}

// TestMigrateDropsLegacyPipelineNameIndex simulates a database created
// before name_key existed: the old `uniqueIndex` on pipelines.name left an
// idx_pipelines_name behind, and AutoMigrate never drops it. Migrate must
// drop it, so a soft-deleted row no longer blocks a fresh create of the
// same display name.
func TestMigrateDropsLegacyPipelineNameIndex(t *testing.T) {
	logger := slog.New(slog.NewJSONHandler(os.Stderr, nil))
	db, err := Open(Config{Backend: BackendSQLite, SQLitePath: t.TempDir() + "/legacy-name.db"}, logger)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer Close(db)
	if err := Migrate(db, logger); err != nil {
		t.Fatalf("Migrate: %v", err)
	}
	// Recreate the legacy index and plant a soft-deleted row under it.
	if err := db.Exec("CREATE UNIQUE INDEX idx_pipelines_name ON pipelines (name)").Error; err != nil {
		t.Fatalf("create legacy index: %v", err)
	}
	if err := db.Exec("INSERT INTO pipelines (name, name_key, deleted_at, created_at, updated_at) VALUES ('t', 't', datetime('now'), datetime('now'), datetime('now'))").Error; err != nil {
		t.Fatalf("plant deleted row: %v", err)
	}
	// Re-migrate: the legacy index must go, and a fresh create of "t" must
	// succeed (the live-name index only sees live rows).
	if err := Migrate(db, logger); err != nil {
		t.Fatalf("Migrate again: %v", err)
	}
	var count int64
	if err := db.Raw("SELECT COUNT(*) FROM sqlite_master WHERE type = 'index' AND name = 'idx_pipelines_name'").Scan(&count).Error; err != nil {
		t.Fatalf("count legacy index: %v", err)
	}
	if count != 0 {
		t.Errorf("legacy idx_pipelines_name still present after Migrate")
	}
	srv := NewServer(db)
	if _, err := srv.CreatePipeline(context.Background(), &dbpb.CreatePipelineRequest{Name: "t"}); err != nil {
		t.Fatalf("CreatePipeline(t) after legacy-index drop: %v", err)
	}
}
