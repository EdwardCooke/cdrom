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

// TestEnvironmentSoftDeleteRevive verifies the F-17 tombstone cycle: deleting
// hides the environment (lists, gets, pipeline saves) but keeps its policy,
// labels, and display position; creating the same name again revives the row
// in place (no unique-key collision, no rank shift); restoring brings it back
// exactly as it was.
func TestEnvironmentSoftDeleteRevive(t *testing.T) {
	logger := slog.New(slog.NewJSONHandler(os.Stderr, nil))
	db, err := Open(Config{Backend: BackendSQLite, SQLitePath: t.TempDir() + "/env-soft-delete.db"}, logger)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer Close(db)
	if err := Migrate(db, logger); err != nil {
		t.Fatalf("Migrate: %v", err)
	}
	srv := NewServer(db)
	ctx := context.Background()

	// Seed two environments so the deleted one's rank is observable.
	if _, err := srv.CreateEnvironment(ctx, &dbpb.CreateEnvironmentRequest{Name: "dev"}); err != nil {
		t.Fatalf("CreateEnvironment(dev): %v", err)
	}
	created, err := srv.CreateEnvironment(ctx, &dbpb.CreateEnvironmentRequest{
		Name:             "staging",
		Description:      "staging target",
		RequiresApproval: true,
		Labels:           map[string]string{"tier": "pre-prod"},
	})
	if err != nil {
		t.Fatalf("CreateEnvironment(staging): %v", err)
	}
	if created.GetPosition() != 1 {
		t.Fatalf("staging position = %d, want 1", created.GetPosition())
	}

	// Delete: hidden from list/get, NotFound on a second delete.
	if _, err := srv.DeleteEnvironment(ctx, &dbpb.DeleteEnvironmentRequest{Name: "staging"}); err != nil {
		t.Fatalf("DeleteEnvironment: %v", err)
	}
	if _, err := srv.DeleteEnvironment(ctx, &dbpb.DeleteEnvironmentRequest{Name: "staging"}); status.Code(err) != codes.NotFound {
		t.Fatalf("second DeleteEnvironment code = %v, want NotFound", status.Code(err))
	}
	if _, err := srv.GetEnvironment(ctx, &dbpb.GetEnvironmentRequest{Name: "staging"}); status.Code(err) != codes.NotFound {
		t.Fatalf("GetEnvironment(deleted) code = %v, want NotFound", status.Code(err))
	}
	list, err := srv.ListEnvironments(ctx, &dbpb.ListEnvironmentsRequest{})
	if err != nil {
		t.Fatalf("ListEnvironments: %v", err)
	}
	if len(list.GetEnvironments()) != 1 || list.GetEnvironments()[0].GetName() != "dev" {
		t.Fatalf("list = %v, want only dev", list.GetEnvironments())
	}
	// A pipeline naming the deleted environment is rejected (hidden = gone).
	if _, err := srv.CreatePipeline(ctx, &dbpb.CreatePipelineRequest{
		Name: "p", Jobs: []*dbpb.JobDefinition{{Key: "d", Name: "d", Environment: "staging"}},
	}); status.Code(err) != codes.InvalidArgument {
		t.Fatalf("CreatePipeline with deleted env code = %v, want InvalidArgument", status.Code(err))
	}
	// GetDeletedEnvironment sees the tombstone.
	deleted, err := srv.GetDeletedEnvironment(ctx, &dbpb.GetDeletedEnvironmentRequest{Name: "staging"})
	if err != nil {
		t.Fatalf("GetDeletedEnvironment: %v", err)
	}
	if deleted.GetName() != "staging" {
		t.Errorf("deleted name = %q, want staging", deleted.GetName())
	}

	// Restore: back exactly as it was (policy, labels, position).
	restored, err := srv.RestoreEnvironment(ctx, &dbpb.RestoreEnvironmentRequest{Name: "staging"})
	if err != nil {
		t.Fatalf("RestoreEnvironment: %v", err)
	}
	if !restored.GetRequiresApproval() || restored.GetDescription() != "staging target" {
		t.Errorf("restored = %+v, want policy preserved", restored)
	}
	if restored.GetPosition() != 1 {
		t.Errorf("restored position = %d, want 1", restored.GetPosition())
	}
	if restored.GetLabels()["tier"] != "pre-prod" {
		t.Errorf("restored labels = %v, want tier=pre-prod", restored.GetLabels())
	}
	if _, err := srv.RestoreEnvironment(ctx, &dbpb.RestoreEnvironmentRequest{Name: "staging"}); status.Code(err) != codes.NotFound {
		t.Fatalf("second RestoreEnvironment code = %v, want NotFound", status.Code(err))
	}

	// Delete again, then CREATE the same name: revives in place (no unique
	// collision), applying the new fields but keeping the rank.
	if _, err := srv.DeleteEnvironment(ctx, &dbpb.DeleteEnvironmentRequest{Name: "staging"}); err != nil {
		t.Fatalf("DeleteEnvironment again: %v", err)
	}
	revived, err := srv.CreateEnvironment(ctx, &dbpb.CreateEnvironmentRequest{
		Name:        "staging",
		Description: "recreated",
	})
	if err != nil {
		t.Fatalf("CreateEnvironment(revive): %v", err)
	}
	if revived.GetId() != created.GetId() {
		t.Errorf("revived id = %d, want original %d (same row)", revived.GetId(), created.GetId())
	}
	if revived.GetPosition() != 1 {
		t.Errorf("revived position = %d, want 1 (rank kept)", revived.GetPosition())
	}
	if revived.GetDescription() != "recreated" {
		t.Errorf("revived description = %q, want recreated", revived.GetDescription())
	}
	if revived.GetRequiresApproval() {
		t.Errorf("revived requires_approval = true, want false (new fields applied)")
	}
}
