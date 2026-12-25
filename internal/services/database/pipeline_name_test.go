package database

import (
	"context"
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
