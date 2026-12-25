package database

import (
	"context"
	"log/slog"
	"os"
	"testing"

	dbpb "cdrom/internal/gen/cdrom/db/v1"
)

// TestMaterializeEnvironmentsFromPipelines verifies that saving a pipeline
// creates bare Environment rows for the environments its job definitions
// name (at the end of the display order, policy untouched), that re-saving
// does not duplicate or reset them, and that ListEnvironments materializes
// definitions saved before the feature existed.
func TestMaterializeEnvironmentsFromPipelines(t *testing.T) {
	logger := slog.New(slog.NewJSONHandler(os.Stderr, nil))
	db, err := Open(Config{Backend: BackendSQLite, SQLitePath: t.TempDir() + "/env-materialize.db"}, logger)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer Close(db)
	if err := Migrate(db, logger); err != nil {
		t.Fatalf("Migrate: %v", err)
	}
	srv := NewServer(db)
	ctx := context.Background()

	list := func() []*dbpb.Environment {
		t.Helper()
		resp, err := srv.ListEnvironments(ctx, &dbpb.ListEnvironmentsRequest{})
		if err != nil {
			t.Fatalf("ListEnvironments: %v", err)
		}
		return resp.GetEnvironments()
	}
	names := func(envs []*dbpb.Environment) []string {
		out := make([]string, 0, len(envs))
		for _, env := range envs {
			out = append(out, env.GetName())
		}
		return out
	}

	// Seed one explicit environment first, so materialized rows must append
	// after it rather than collide at rank 0.
	if _, err := srv.CreateEnvironment(ctx, &dbpb.CreateEnvironmentRequest{Name: "dev", RequiresApproval: true}); err != nil {
		t.Fatalf("CreateEnvironment(dev): %v", err)
	}

	// A pipeline naming superrproduction and dev: only the new name is
	// materialized, appended at the end, with no policy.
	pipe, err := srv.CreatePipeline(ctx, &dbpb.CreatePipelineRequest{
		Name: "super-pipe",
		Jobs: []*dbpb.JobDefinition{
			{Key: "deploy-super", Name: "deploy-super", Environment: "superrproduction"},
			{Key: "deploy-dev", Name: "deploy-dev", Environment: "dev"},
		},
	})
	if err != nil {
		t.Fatalf("CreatePipeline: %v", err)
	}
	envs := list()
	if got, want := names(envs), []string{"dev", "superrproduction"}; len(got) != len(want) || got[0] != want[0] || got[1] != want[1] {
		t.Fatalf("environments = %v, want %v", got, want)
	}
	super := envs[1]
	if super.GetPosition() != 1 {
		t.Errorf("superrproduction position = %d, want 1 (appended)", super.GetPosition())
	}
	if super.GetRequiresApproval() {
		t.Errorf("superrproduction requires_approval = true, want bare (no policy)")
	}
	if envs[0].GetRequiresApproval() != true {
		t.Errorf("dev requires_approval flipped to false, want untouched")
	}

	// Re-saving the same pipeline does not duplicate or reset the row.
	if _, err := srv.UpdatePipeline(ctx, &dbpb.UpdatePipelineRequest{
		Id:   pipe.GetId(),
		Jobs: []*dbpb.JobDefinition{{Key: "deploy-super", Name: "deploy-super", Environment: "superrproduction"}},
	}); err != nil {
		t.Fatalf("UpdatePipeline: %v", err)
	}
	if got := names(list()); len(got) != 2 {
		t.Fatalf("after re-save environments = %v, want 2 rows", got)
	}

	// A definition inserted directly (bypassing the save hooks) is
	// materialized lazily by ListEnvironments.
	if _, err := srv.CreatePipeline(ctx, &dbpb.CreatePipelineRequest{
		Name: "legacy-pipe",
		Jobs: []*dbpb.JobDefinition{{Key: "deploy-qa", Name: "deploy-qa", Environment: "qa"}},
	}); err != nil {
		t.Fatalf("CreatePipeline(legacy): %v", err)
	}
	// Simulate a pre-feature row: delete qa, then list — the lazy pass
	// recreates it at the end.
	if _, err := srv.DeleteEnvironment(ctx, &dbpb.DeleteEnvironmentRequest{Name: "qa"}); err != nil {
		t.Fatalf("DeleteEnvironment(qa): %v", err)
	}
	if got := names(list()); len(got) != 3 || got[2] != "qa" {
		t.Fatalf("after lazy materialize environments = %v, want qa appended third", got)
	}
}
