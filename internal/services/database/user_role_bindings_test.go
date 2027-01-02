package database

import (
	"context"
	"strconv"
	"testing"

	dbpb "cdrom/internal/gen/cdrom/db/v1"
)

// TestUserRolesAreBindings pins the single-source-of-truth contract: user
// roles live ONLY in RoleBinding rows (principal_kind "user", numeric id,
// unscoped manual lane); the wire projection is hydrated from them, and
// UpdateIDPUser with roles_set reconciles the lane definitively — including
// stripping every manual binding when the set is empty.
// TestUserRolesProjectEveryBinding pins the projection rule: every binding
// feeds the wire Roles (scope is a property of the ROLE, resolved by the
// authz engine from the role catalog — the projection carries no scope).
func TestUserRolesProjectEveryBinding(t *testing.T) {
	client := startServer(t)
	ctx := context.Background()

	created, err := client.CreateUser(ctx, &dbpb.CreateIDPUserRequest{
		User: &dbpb.IDPUser{Username: "scopedtok", PasswordHash: "h", Roles: []string{"viewer"}},
	})
	if err != nil {
		t.Fatalf("CreateUser: %v", err)
	}
	id := created.GetId()
	if _, err := client.AddRoleBinding(ctx, &dbpb.AddRoleBindingRequest{
		PrincipalKind: "user", PrincipalId: strconv.FormatInt(id, 10), RoleName: "operator",
	}); err != nil {
		t.Fatalf("AddRoleBinding: %v", err)
	}
	got, err := client.GetIDPUser(ctx, &dbpb.GetIDPUserRequest{Id: id})
	if err != nil {
		t.Fatalf("GetIDPUser: %v", err)
	}
	if len(got.GetRoles()) != 2 {
		t.Errorf("wire roles = %v, want [operator viewer]", got.GetRoles())
	}
	bound, err := client.ListRoleBindings(ctx, &dbpb.ListRoleBindingsRequest{PrincipalId: strconv.FormatInt(id, 10)})
	if err != nil {
		t.Fatalf("ListRoleBindings: %v", err)
	}
	if len(bound.GetBindings()) != 2 {
		t.Errorf("bindings = %v, want 2 (viewer + operator)", bound.GetBindings())
	}
}

func TestUserRolesAreBindings(t *testing.T) {
	client := startServer(t)
	ctx := context.Background()

	created, err := client.CreateUser(ctx, &dbpb.CreateIDPUserRequest{
		User: &dbpb.IDPUser{Username: "bindy", PasswordHash: "h", Roles: []string{"viewer", "operator"}},
	})
	if err != nil {
		t.Fatalf("CreateUser: %v", err)
	}
	id := created.GetId()
	if len(created.GetRoles()) != 2 {
		t.Fatalf("created roles = %v, want [operator viewer]", created.GetRoles())
	}

	// The bindings carry the fact, keyed by the NUMERIC id.
	bound, err := client.ListRoleBindings(ctx, &dbpb.ListRoleBindingsRequest{PrincipalKind: "user", PrincipalId: strconv.FormatInt(id, 10)})
	if err != nil {
		t.Fatalf("ListRoleBindings: %v", err)
	}
	if len(bound.GetBindings()) != 2 {
		t.Fatalf("bindings = %v, want 2", bound.GetBindings())
	}
	for _, b := range bound.GetBindings() {
		if b.GetOrigin() != "manual" {
			t.Errorf("binding %+v: want manual", b)
		}
	}

	// A profile-only update (roles_set false) leaves the lane untouched.
	if _, err := client.UpdateIDPUser(ctx, &dbpb.UpdateIDPUserRequest{
		User: &dbpb.IDPUser{Id: id, FirstName: "Bindy"},
	}); err != nil {
		t.Fatalf("profile update: %v", err)
	}
	got, err := client.GetIDPUser(ctx, &dbpb.GetIDPUserRequest{Id: id})
	if err != nil {
		t.Fatalf("GetIDPUser: %v", err)
	}
	if len(got.GetRoles()) != 2 {
		t.Errorf("roles after profile update = %v, want 2", got.GetRoles())
	}

	// A definite empty set strips every manual binding.
	updated, err := client.UpdateIDPUser(ctx, &dbpb.UpdateIDPUserRequest{
		User:     &dbpb.IDPUser{Id: id},
		RolesSet: true,
	})
	if err != nil {
		t.Fatalf("strip update: %v", err)
	}
	if len(updated.GetRoles()) != 0 {
		t.Errorf("roles after strip = %v, want empty", updated.GetRoles())
	}
	remaining, err := client.ListRoleBindings(ctx, &dbpb.ListRoleBindingsRequest{PrincipalKind: "user", PrincipalId: strconv.FormatInt(id, 10)})
	if err != nil {
		t.Fatalf("ListRoleBindings after strip: %v", err)
	}
	if len(remaining.GetBindings()) != 0 {
		t.Errorf("bindings after strip = %v, want none", remaining.GetBindings())
	}

	// And a definite set re-adds exactly those roles.
	restored, err := client.UpdateIDPUser(ctx, &dbpb.UpdateIDPUserRequest{
		User:     &dbpb.IDPUser{Id: id, Roles: []string{"admin"}},
		RolesSet: true,
	})
	if err != nil {
		t.Fatalf("restore update: %v", err)
	}
	if len(restored.GetRoles()) != 1 || restored.GetRoles()[0] != "admin" {
		t.Errorf("roles after restore = %v, want [admin]", restored.GetRoles())
	}
}
