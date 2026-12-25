package database

import (
	"context"
	"log/slog"
	"os"
	"testing"

	dbpb "cdrom/internal/gen/cdrom/db/v1"
)

// TestEnvironmentOrdering verifies display positions: creates append at the
// end, ReorderEnvironments assigns dense ranks in the given order (ignoring
// unknowns, trailing un-named rows in their current order), and ListEnvironments
// returns the ordered list.
func TestEnvironmentOrdering(t *testing.T) {
	logger := slog.New(slog.NewJSONHandler(os.Stderr, nil))
	db, err := Open(Config{Backend: BackendSQLite, SQLitePath: t.TempDir() + "/env-order.db"}, logger)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer Close(db)
	if err := Migrate(db, logger); err != nil {
		t.Fatalf("Migrate: %v", err)
	}
	srv := NewServer(db)
	ctx := context.Background()

	create := func(name string) {
		t.Helper()
		if _, err := srv.CreateEnvironment(ctx, &dbpb.CreateEnvironmentRequest{Name: name}); err != nil {
			t.Fatalf("CreateEnvironment(%s): %v", name, err)
		}
	}
	create("production")
	create("staging")
	create("dev")

	list := func() []*dbpb.Environment {
		t.Helper()
		resp, err := srv.ListEnvironments(ctx, &dbpb.ListEnvironmentsRequest{})
		if err != nil {
			t.Fatalf("ListEnvironments: %v", err)
		}
		return resp.GetEnvironments()
	}
	assertOrder := func(envs []*dbpb.Environment, want []string) {
		t.Helper()
		if len(envs) != len(want) {
			t.Fatalf("got %d environments, want %d (%v)", len(envs), len(want), want)
		}
		for i, name := range want {
			if envs[i].GetName() != name {
				t.Errorf("envs[%d] = %q, want %q", i, envs[i].GetName(), name)
			}
			if envs[i].GetPosition() != int32(i) {
				t.Errorf("envs[%d] (%s) position = %d, want %d", i, name, envs[i].GetPosition(), i)
			}
		}
	}

	// Creates append in creation order.
	assertOrder(list(), []string{"production", "staging", "dev"})

	// Reorder: staging before production, dev un-named trails, unknown ignored.
	resp, err := srv.ReorderEnvironments(ctx, &dbpb.ReorderEnvironmentsRequest{
		Names: []string{"staging", "production", "nonexistent"},
	})
	if err != nil {
		t.Fatalf("ReorderEnvironments: %v", err)
	}
	assertOrder(resp.GetEnvironments(), []string{"staging", "production", "dev"})
	assertOrder(list(), []string{"staging", "production", "dev"})

	// A new create appends after the current last rank.
	create("qa")
	assertOrder(list(), []string{"staging", "production", "dev", "qa"})
}
