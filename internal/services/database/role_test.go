package database

import (
	"context"
	"log/slog"
	"os"
	"testing"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	dbpb "cdrom/internal/gen/cdrom/db/v1"
	"cdrom/internal/models"
)

// TestSeedBuiltInRoles verifies that seeding inserts the built-in roles and is
// idempotent (a second call does not duplicate or overwrite them).
func TestSeedBuiltInRoles(t *testing.T) {
	logger := slog.New(slog.NewJSONHandler(os.Stderr, nil))
	dbPath := t.TempDir() + "/seed.db"
	db, err := Open(Config{Backend: BackendSQLite, SQLitePath: dbPath}, logger)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer Close(db)
	if err := Migrate(db, logger); err != nil {
		t.Fatalf("Migrate: %v", err)
	}
	s := NewServer(db)
	ctx := context.Background()

	if err := s.SeedBuiltInRoles(ctx); err != nil {
		t.Fatalf("SeedBuiltInRoles: %v", err)
	}
	// All four built-in roles exist and are marked built-in.
	for _, name := range []string{"admin", "operator", "viewer", "user"} {
		role, err := s.GetRole(ctx, &dbpb.GetRoleRequest{Name: name})
		if err != nil {
			t.Fatalf("GetRole(%s): %v", name, err)
		}
		if !role.GetBuiltIn() {
			t.Errorf("role %s: built_in = false, want true", name)
		}
	}
	// Idempotent: seeding again does not error or duplicate.
	if err := s.SeedBuiltInRoles(ctx); err != nil {
		t.Fatalf("second SeedBuiltInRoles: %v", err)
	}
	resp, err := s.ListRoles(ctx, &dbpb.ListRolesRequest{})
	if err != nil {
		t.Fatalf("ListRoles: %v", err)
	}
	if got := len(resp.GetRoles()); got != 4 {
		t.Errorf("ListRoles after re-seed = %d roles, want 4 (no duplicates)", got)
	}

	// The admin role carries the SCIM key permissions (catalog parity).
	admin, err := s.GetRole(ctx, &dbpb.GetRoleRequest{Name: "admin"})
	if err != nil {
		t.Fatalf("GetRole(admin): %v", err)
	}
	has := func(p string) bool {
		for _, x := range admin.GetPermissions() {
			if x == p {
				return true
			}
		}
		return false
	}
	for _, p := range []string{
		"scim-keys.can-view", "scim-keys.can-create", "scim-keys.can-edit",
		"scim-keys.can-revoke", "scim-keys.can-reinstate",
	} {
		if !has(p) {
			t.Errorf("admin role lacks %q (catalog parity)", p)
		}
	}

	// Upgrade path: an OLD installation's admin role (predating newer
	// permissions) converges onto the current catalog at the next seed.
	var adminRow models.Role
	if err := db.Where("name = ?", "admin").First(&adminRow).Error; err != nil {
		t.Fatalf("load admin row: %v", err)
	}
	adminRow.Permissions = []string{"pipelines.can-view", "runs.can-trigger"}
	if err := db.Save(&adminRow).Error; err != nil {
		t.Fatalf("simulate stale admin: %v", err)
	}
	if err := s.SeedBuiltInRoles(ctx); err != nil {
		t.Fatalf("third SeedBuiltInRoles (upgrade): %v", err)
	}
	admin, err = s.GetRole(ctx, &dbpb.GetRoleRequest{Name: "admin"})
	if err != nil {
		t.Fatalf("GetRole(admin, after upgrade): %v", err)
	}
	if !has("scim-keys.can-reinstate") || !has("pipelines.can-view") {
		t.Errorf("admin did not converge onto the catalog: %v", admin.GetPermissions())
	}
	// Operator/viewer/user are untouched by the reconciliation.
	op, err := s.GetRole(ctx, &dbpb.GetRoleRequest{Name: "operator"})
	if err != nil {
		t.Fatalf("GetRole(operator): %v", err)
	}
	if len(op.GetPermissions()) != 7 {
		t.Errorf("operator permissions perturbed: %v", op.GetPermissions())
	}
}

func TestRoleCRUD(t *testing.T) {
	client := startServer(t)
	ctx := context.Background()

	// Create a custom role.
	role, err := client.CreateRole(ctx, &dbpb.CreateRoleRequest{
		Name:        "pipeline-owner",
		Description: "owns a pipeline",
		Permissions: []string{"pipelines.can-view", "pipelines.can-edit", "runs.can-trigger"},
	})
	if err != nil {
		t.Fatalf("CreateRole: %v", err)
	}
	if role.GetBuiltIn() {
		t.Errorf("custom role built_in = true, want false")
	}

	// A custom role cannot take a built-in name.
	if _, err := client.CreateRole(ctx, &dbpb.CreateRoleRequest{Name: "admin"}); status.Code(err) != codes.InvalidArgument {
		t.Errorf("CreateRole(admin) code = %v, want InvalidArgument", status.Code(err))
	}
	// A custom role cannot take an existing name.
	if _, err := client.CreateRole(ctx, &dbpb.CreateRoleRequest{Name: "pipeline-owner"}); status.Code(err) != codes.AlreadyExists {
		t.Errorf("CreateRole(dup) code = %v, want AlreadyExists", status.Code(err))
	}
	// An unknown permission is rejected.
	if _, err := client.CreateRole(ctx, &dbpb.CreateRoleRequest{Name: "bad", Permissions: []string{"nope.can-do"}}); status.Code(err) != codes.InvalidArgument {
		t.Errorf("CreateRole(unknown perm) code = %v, want InvalidArgument", status.Code(err))
	}
	// A role can be created already scoped to pipelines.
	scopedRole, err := client.CreateRole(ctx, &dbpb.CreateRoleRequest{
		Name: "scoped-demo", Permissions: []string{"pipelines.can-view"}, PipelineIds: []int64{5},
	})
	if err != nil {
		t.Fatalf("CreateRole (scoped): %v", err)
	}
	if got := scopedRole.GetPipelineIds(); len(got) != 1 || got[0] != 5 {
		t.Errorf("created scoped role pipeline_ids = %v, want [5]", got)
	}
	if _, err := client.DeleteRole(ctx, &dbpb.DeleteRoleRequest{Name: "scoped-demo"}); err != nil {
		t.Fatalf("DeleteRole (scoped-demo): %v", err)
	}

	// Get the role back.
	got, err := client.GetRole(ctx, &dbpb.GetRoleRequest{Name: "pipeline-owner"})
	if err != nil {
		t.Fatalf("GetRole: %v", err)
	}
	if len(got.GetPermissions()) != 3 {
		t.Errorf("GetRole permissions = %d, want 3", len(got.GetPermissions()))
	}
	if len(got.GetPipelineIds()) != 0 {
		t.Errorf("GetRole pipeline_ids = %v, want empty (unscoped)", got.GetPipelineIds())
	}

	// Update the custom role's permission set.
	updated, err := client.UpdateRole(ctx, &dbpb.UpdateRoleRequest{
		Name:        "pipeline-owner",
		Permissions: []string{"pipelines.can-view", "runs.can-trigger", "runs.can-cancel"},
	})
	if err != nil {
		t.Fatalf("UpdateRole: %v", err)
	}
	if len(updated.GetPermissions()) != 3 {
		t.Errorf("UpdateRole permissions = %d, want 3", len(updated.GetPermissions()))
	}

	// Scope the role to pipelines (normalised: [9, 7, 9] -> [7, 9]); a
	// non-positive id is rejected.
	scoped, err := client.UpdateRole(ctx, &dbpb.UpdateRoleRequest{
		Name:           "pipeline-owner",
		PipelineIds:    []int64{9, 7, 9},
		PipelineIdsSet: true,
	})
	if err != nil {
		t.Fatalf("UpdateRole (scope): %v", err)
	}
	if got := scoped.GetPipelineIds(); len(got) != 2 || got[0] != 7 || got[1] != 9 {
		t.Errorf("scoped role pipeline_ids = %v, want [7 9]", got)
	}
	if _, err := client.UpdateRole(ctx, &dbpb.UpdateRoleRequest{
		Name: "pipeline-owner", PipelineIds: []int64{0}, PipelineIdsSet: true,
	}); status.Code(err) != codes.InvalidArgument {
		t.Errorf("UpdateRole(zero pipeline) code = %v, want InvalidArgument", status.Code(err))
	}
	// An update WITHOUT pipeline_ids_set leaves the scope untouched.
	untouched, err := client.UpdateRole(ctx, &dbpb.UpdateRoleRequest{
		Name: "pipeline-owner", Description: "still scoped",
	})
	if err != nil {
		t.Fatalf("UpdateRole (no scope field): %v", err)
	}
	if got := untouched.GetPipelineIds(); len(got) != 2 || got[0] != 7 || got[1] != 9 {
		t.Errorf("scope after scope-less update = %v, want [7 9] (preserved)", got)
	}
	// A definite empty set un-scopes the role.
	unscoped, err := client.UpdateRole(ctx, &dbpb.UpdateRoleRequest{
		Name: "pipeline-owner", PipelineIdsSet: true,
	})
	if err != nil {
		t.Fatalf("UpdateRole (un-scope): %v", err)
	}
	if len(unscoped.GetPipelineIds()) != 0 {
		t.Errorf("un-scoped role pipeline_ids = %v, want empty", unscoped.GetPipelineIds())
	}

	// A built-in role cannot be edited.
	if _, err := client.UpdateRole(ctx, &dbpb.UpdateRoleRequest{Name: "admin", Permissions: []string{"pipelines.can-view"}}); status.Code(err) != codes.InvalidArgument {
		t.Errorf("UpdateRole(admin) code = %v, want InvalidArgument", status.Code(err))
	}
	// A built-in role cannot be deleted.
	if _, err := client.DeleteRole(ctx, &dbpb.DeleteRoleRequest{Name: "admin"}); status.Code(err) != codes.InvalidArgument {
		t.Errorf("DeleteRole(admin) code = %v, want InvalidArgument", status.Code(err))
	}

	// Delete the custom role.
	if _, err := client.DeleteRole(ctx, &dbpb.DeleteRoleRequest{Name: "pipeline-owner"}); err != nil {
		t.Fatalf("DeleteRole: %v", err)
	}
	if _, err := client.GetRole(ctx, &dbpb.GetRoleRequest{Name: "pipeline-owner"}); status.Code(err) != codes.NotFound {
		t.Errorf("GetRole(deleted) code = %v, want NotFound", status.Code(err))
	}
}

// TestRoleRename covers renaming a custom role: the role row, its bindings,
// and other roles' includes all move to the new name in one update; a rename
// onto a built-in or existing name is rejected.
func TestRoleRename(t *testing.T) {
	client := startServer(t)
	ctx := context.Background()

	if _, err := client.CreateRole(ctx, &dbpb.CreateRoleRequest{
		Name: "old-name", Permissions: []string{"pipelines.can-view"},
	}); err != nil {
		t.Fatalf("CreateRole old-name: %v", err)
	}
	if _, err := client.CreateRole(ctx, &dbpb.CreateRoleRequest{
		Name: "consumer", Permissions: []string{"runs.can-trigger"}, Includes: []string{"old-name"},
	}); err != nil {
		t.Fatalf("CreateRole consumer: %v", err)
	}
	if _, err := client.AddRoleBinding(ctx, &dbpb.AddRoleBindingRequest{
		PrincipalKind: "user", PrincipalId: "42", RoleName: "old-name",
	}); err != nil {
		t.Fatalf("AddRoleBinding: %v", err)
	}

	renamed, err := client.UpdateRole(ctx, &dbpb.UpdateRoleRequest{Name: "old-name", NewName: "new-name"})
	if err != nil {
		t.Fatalf("UpdateRole rename: %v", err)
	}
	if renamed.GetName() != "new-name" {
		t.Fatalf("renamed name = %q, want new-name", renamed.GetName())
	}
	if _, err := client.GetRole(ctx, &dbpb.GetRoleRequest{Name: "old-name"}); status.Code(err) != codes.NotFound {
		t.Errorf("GetRole(old-name) code = %v, want NotFound", status.Code(err))
	}
	bindings, err := client.ListRoleBindings(ctx, &dbpb.ListRoleBindingsRequest{PrincipalId: "42"})
	if err != nil {
		t.Fatalf("ListRoleBindings: %v", err)
	}
	if len(bindings.GetBindings()) != 1 || bindings.GetBindings()[0].GetRoleName() != "new-name" {
		t.Errorf("bindings = %v, want one new-name binding", bindings.GetBindings())
	}
	consumer, err := client.GetRole(ctx, &dbpb.GetRoleRequest{Name: "consumer"})
	if err != nil {
		t.Fatalf("GetRole consumer: %v", err)
	}
	if len(consumer.GetIncludes()) != 1 || consumer.GetIncludes()[0] != "new-name" {
		t.Errorf("consumer includes = %v, want [new-name]", consumer.GetIncludes())
	}

	// Rename onto a built-in or an existing name is rejected.
	if _, err := client.UpdateRole(ctx, &dbpb.UpdateRoleRequest{Name: "new-name", NewName: "admin"}); status.Code(err) != codes.InvalidArgument {
		t.Errorf("rename to admin code = %v, want InvalidArgument", status.Code(err))
	}
	if _, err := client.UpdateRole(ctx, &dbpb.UpdateRoleRequest{Name: "new-name", NewName: "consumer"}); status.Code(err) != codes.AlreadyExists {
		t.Errorf("rename to consumer code = %v, want AlreadyExists", status.Code(err))
	}
}

func TestRoleBindingCRUD(t *testing.T) {
	client := startServer(t)
	ctx := context.Background()

	// Add a binding (scope lives on the role, not the binding).
	binding, err := client.AddRoleBinding(ctx, &dbpb.AddRoleBindingRequest{
		PrincipalKind: "user",
		PrincipalId:   "42",
		RoleName:      "operator",
	})
	if err != nil {
		t.Fatalf("AddRoleBinding: %v", err)
	}

	// Idempotent on (principal, role): adding the same binding again returns
	// the existing one.
	again, err := client.AddRoleBinding(ctx, &dbpb.AddRoleBindingRequest{
		PrincipalKind: "user",
		PrincipalId:   "42",
		RoleName:      "operator",
	})
	if err != nil {
		t.Fatalf("AddRoleBinding (idempotent): %v", err)
	}
	if again.GetId() != binding.GetId() {
		t.Errorf("idempotent binding id = %d, want %d", again.GetId(), binding.GetId())
	}

	// A second binding for a different role coexists.
	other, err := client.AddRoleBinding(ctx, &dbpb.AddRoleBindingRequest{
		PrincipalKind: "user",
		PrincipalId:   "42",
		RoleName:      "viewer",
	})
	if err != nil {
		t.Fatalf("AddRoleBinding (viewer): %v", err)
	}

	// List bindings for the principal.
	resp, err := client.ListRoleBindings(ctx, &dbpb.ListRoleBindingsRequest{PrincipalId: "42"})
	if err != nil {
		t.Fatalf("ListRoleBindings: %v", err)
	}
	if got := len(resp.GetBindings()); got != 2 {
		t.Errorf("ListRoleBindings = %d, want 2", got)
	}

	// Filter by role.
	byRole, err := client.ListRoleBindings(ctx, &dbpb.ListRoleBindingsRequest{RoleName: "operator"})
	if err != nil {
		t.Fatalf("ListRoleBindings (role): %v", err)
	}
	if got := len(byRole.GetBindings()); got != 1 {
		t.Errorf("ListRoleBindings(role) = %d, want 1", got)
	}

	// Delete the viewer binding.
	if _, err := client.DeleteRoleBinding(ctx, &dbpb.DeleteRoleBindingRequest{Id: other.GetId()}); err != nil {
		t.Fatalf("DeleteRoleBinding: %v", err)
	}
	after, err := client.ListRoleBindings(ctx, &dbpb.ListRoleBindingsRequest{PrincipalId: "42"})
	if err != nil {
		t.Fatalf("ListRoleBindings (after delete): %v", err)
	}
	if got := len(after.GetBindings()); got != 1 {
		t.Errorf("ListRoleBindings after delete = %d, want 1", got)
	}

	// Deleting a missing binding is NotFound.
	if _, err := client.DeleteRoleBinding(ctx, &dbpb.DeleteRoleBindingRequest{Id: 999999}); status.Code(err) != codes.NotFound {
		t.Errorf("DeleteRoleBinding(missing) code = %v, want NotFound", status.Code(err))
	}
}

// TestUpdateRoleBinding pins the PUT semantics: principal and role are
// replaced wholesale, the id and origin survive, and a missing id is NotFound.
func TestUpdateRoleBinding(t *testing.T) {
	client := startServer(t)
	ctx := context.Background()

	created, err := client.AddRoleBinding(ctx, &dbpb.AddRoleBindingRequest{
		PrincipalKind: "user",
		PrincipalId:   "42",
		RoleName:      "operator",
		Origin:        "scim_group",
	})
	if err != nil {
		t.Fatalf("AddRoleBinding: %v", err)
	}

	updated, err := client.UpdateRoleBinding(ctx, &dbpb.UpdateRoleBindingRequest{
		Id:            created.GetId(),
		PrincipalKind: "service-account",
		PrincipalId:   "99",
		RoleName:      "viewer",
	})
	if err != nil {
		t.Fatalf("UpdateRoleBinding: %v", err)
	}
	if updated.GetId() != created.GetId() || updated.GetPrincipalKind() != "service-account" ||
		updated.GetPrincipalId() != "99" || updated.GetRoleName() != "viewer" {
		t.Errorf("updated binding = %+v, want service-account 99 viewer", updated)
	}
	if updated.GetOrigin() != "scim_group" {
		t.Errorf("updated origin = %q, want scim_group (preserved)", updated.GetOrigin())
	}

	if _, err := client.UpdateRoleBinding(ctx, &dbpb.UpdateRoleBindingRequest{
		Id: 999999, PrincipalKind: "user", PrincipalId: "1", RoleName: "viewer",
	}); status.Code(err) != codes.NotFound {
		t.Errorf("UpdateRoleBinding(missing) code = %v, want NotFound", status.Code(err))
	}
}

func TestPublishRoleChange(t *testing.T) {
	client := startServer(t)
	ctx := context.Background()
	resp, err := client.PublishRoleChange(ctx, &dbpb.PublishRoleChangeRequest{})
	if err != nil {
		t.Fatalf("PublishRoleChange: %v", err)
	}
	if resp.GetId() == 0 {
		t.Errorf("PublishRoleChange id = 0, want non-zero")
	}
}
