package database

import (
	"context"
	"log/slog"
	"os"
	"strings"
	"testing"

	dbpb "cdrom/internal/gen/cdrom/db/v1"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// TestPipelineRequiresExistingEnvironments verifies the F-17 rule: a job
// definition may only name an environment that already exists — saving a
// pipeline that names an unknown one fails with InvalidArgument naming it,
// and the save is atomic (no partial pipeline). Once the environment is
// created, the same save succeeds.
func TestPipelineRequiresExistingEnvironments(t *testing.T) {
	logger := slog.New(slog.NewJSONHandler(os.Stderr, nil))
	db, err := Open(Config{Backend: BackendSQLite, SQLitePath: t.TempDir() + "/env-required.db"}, logger)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer Close(db)
	if err := Migrate(db, logger); err != nil {
		t.Fatalf("Migrate: %v", err)
	}
	srv := NewServer(db)
	ctx := context.Background()

	if _, err := srv.CreateEnvironment(ctx, &dbpb.CreateEnvironmentRequest{Name: "dev"}); err != nil {
		t.Fatalf("CreateEnvironment(dev): %v", err)
	}

	jobs := []*dbpb.JobDefinition{
		{Key: "deploy-dev", Name: "deploy-dev", Environment: "dev"},
		{Key: "deploy-super", Name: "deploy-super", Environment: "superrproduction"},
		{Key: "build", Name: "build", TargetGroup: "default"}, // no environment: exempt
	}
	_, err = srv.CreatePipeline(ctx, &dbpb.CreatePipelineRequest{Name: "super-pipe", Jobs: jobs})
	if status.Code(err) != codes.InvalidArgument {
		t.Fatalf("CreatePipeline code = %v, want InvalidArgument (err = %v)", status.Code(err), err)
	}
	if !strings.Contains(err.Error(), "superrproduction") {
		t.Errorf("error = %q, want it to name the unknown environment", err.Error())
	}
	// Atomic: the failed create left no pipeline behind.
	if resp, lerr := srv.ListPipelines(ctx, &dbpb.ListPipelinesRequest{}); lerr != nil || len(resp.GetPipelines()) != 0 {
		t.Fatalf("pipelines after failed create = %v (err %v), want none", resp.GetPipelines(), lerr)
	}

	// Create the environment first, then the same save succeeds.
	if _, err := srv.CreateEnvironment(ctx, &dbpb.CreateEnvironmentRequest{Name: "superrproduction"}); err != nil {
		t.Fatalf("CreateEnvironment(superrproduction): %v", err)
	}
	pipe, err := srv.CreatePipeline(ctx, &dbpb.CreatePipelineRequest{Name: "super-pipe", Jobs: jobs})
	if err != nil {
		t.Fatalf("CreatePipeline after env created: %v", err)
	}

	// Updates validate too: renaming a definition to an unknown environment
	// fails and leaves the stored definition untouched.
	if _, err := srv.UpdatePipeline(ctx, &dbpb.UpdatePipelineRequest{
		Id:   pipe.GetId(),
		Jobs: []*dbpb.JobDefinition{{Key: "deploy-super", Name: "deploy-super", Environment: "typo-env"}},
	}); status.Code(err) != codes.InvalidArgument {
		t.Fatalf("UpdatePipeline code = %v, want InvalidArgument (err = %v)", status.Code(err), err)
	}
	fetched, err := srv.GetPipeline(ctx, &dbpb.GetPipelineRequest{Id: pipe.GetId()})
	if err != nil {
		t.Fatalf("GetPipeline: %v", err)
	}
	if len(fetched.GetJobs()) != 3 {
		t.Fatalf("fetched jobs = %d, want the original 3 (update rolled back)", len(fetched.GetJobs()))
	}
}
