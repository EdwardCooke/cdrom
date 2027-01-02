package database

import (
	"context"
	"testing"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	dbpb "cdrom/internal/gen/cdrom/db/v1"
)

// TestScimMappingGroupCRUD exercises the F-28.5 mapping sets against a real
// SQLite-backed Database service: create/get/list, whole-set replace on
// update, duplicate-name rejection, entry validation, and the key
// attachment lifecycle (attach at create, re-attach/detach on update,
// detach-all on delete).
func TestScimMappingGroupCRUD(t *testing.T) {
	client := startServer(t)
	ctx := context.Background()

	// Create a set: one rule covering TWO group names with TWO targets
	// (expands to 4 stored pairs), plus a single-pair rule.
	created, err := client.CreateScimMappingGroup(ctx, &dbpb.CreateScimMappingGroupRequest{
		Name:        "corp",
		Description: "Corporate connector mapping",
		Entries: []*dbpb.ScimMappingEntry{
			{GroupNames: []string{"Corp Admins", "Corp Operators"}, Targets: []string{"admin", "operator"}},
			{GroupNames: []string{"Corp Reviewers"}, Targets: []string{"viewer"}},
		},
	})
	if err != nil {
		t.Fatalf("CreateScimMappingGroup: %v", err)
	}
	// Regrouping is per-target: the 2×2 rule returns as two rules (one per
	// target, each carrying both group names) plus the single-pair rule.
	if created.GetId() <= 0 || len(created.GetEntries()) != 3 {
		t.Fatalf("created = %+v, want id + 3 regrouped rules", created)
	}
	if len(created.GetEntries()[0].GetGroupNames()) != 2 || len(created.GetEntries()[0].GetTargets()) != 1 {
		t.Errorf("first rule = %+v, want 2 group names x 1 target", created.GetEntries()[0])
	}
	id := created.GetId()

	// Duplicate name is AlreadyExists.
	if _, err := client.CreateScimMappingGroup(ctx, &dbpb.CreateScimMappingGroupRequest{Name: "corp"}); status.Code(err) != codes.AlreadyExists {
		t.Errorf("duplicate name code = %v, want AlreadyExists", status.Code(err))
	}
	// Entry validation: blank group, blank target, duplicate pair, no groups.
	for _, tc := range []struct {
		label   string
		entries []*dbpb.ScimMappingEntry
	}{
		{"blank group", []*dbpb.ScimMappingEntry{{GroupNames: []string{" "}, Targets: []string{"admin"}}}},
		{"blank target", []*dbpb.ScimMappingEntry{{GroupNames: []string{"G"}, Targets: []string{""}}}},
		{"dup pair", []*dbpb.ScimMappingEntry{{GroupNames: []string{"G"}, Targets: []string{"admin"}}, {GroupNames: []string{"G"}, Targets: []string{"admin"}}}},
		{"no groups", []*dbpb.ScimMappingEntry{{Targets: []string{"admin"}}}},
	} {
		if _, err := client.CreateScimMappingGroup(ctx, &dbpb.CreateScimMappingGroupRequest{Name: "bad-" + tc.label, Entries: tc.entries}); status.Code(err) != codes.InvalidArgument {
			t.Errorf("%s: code = %v, want InvalidArgument", tc.label, status.Code(err))
		}
	}

	// Attach at create: a key pointing at a missing set is NotFound.
	req := mkScimKeyReq("attached")
	req.Key.MappingGroupId = 9999
	if _, err := client.CreateScimKey(ctx, req); status.Code(err) != codes.NotFound {
		t.Errorf("create with missing set code = %v, want NotFound", status.Code(err))
	}
	num := uint64(id)
	req.Key.MappingGroupId = num
	key, err := client.CreateScimKey(ctx, req)
	if err != nil {
		t.Fatalf("CreateScimKey attached: %v", err)
	}
	if key.GetMappingGroupId() != num {
		t.Errorf("key mapping_group_id = %d, want %d", key.GetMappingGroupId(), num)
	}

	// Update replaces the WHOLE entry list (omitted entries vanish) and
	// renames only when asked.
	updated, err := client.UpdateScimMappingGroup(ctx, &dbpb.UpdateScimMappingGroupRequest{
		Id:      id,
		HasName: true,
		Name:    "corp-renamed",
		Entries: []*dbpb.ScimMappingEntry{{GroupNames: []string{"Corp Admins", "Corp Operators"}, Targets: []string{"operator"}}},
	})
	if err != nil {
		t.Fatalf("UpdateScimMappingGroup: %v", err)
	}
	if updated.GetName() != "corp-renamed" || len(updated.GetEntries()) != 1 || len(updated.GetEntries()[0].GetGroupNames()) != 2 || updated.GetEntries()[0].GetTargets()[0] != "operator" {
		t.Errorf("updated = %+v, want renamed + 1 rule (2 groups -> operator)", updated)
	}
	// Detach via update (zero id), then re-attach.
	detached, err := client.UpdateScimKey(ctx, &dbpb.UpdateScimKeyRequest{Id: key.GetId(), HasMappingGroupId: true, MappingGroupId: 0})
	if err != nil || detached.GetMappingGroupId() != 0 {
		t.Errorf("detach = %v (%v), want zero mapping_group_id", detached.GetMappingGroupId(), err)
	}
	reattached, err := client.UpdateScimKey(ctx, &dbpb.UpdateScimKeyRequest{Id: key.GetId(), HasMappingGroupId: true, MappingGroupId: num})
	if err != nil || reattached.GetMappingGroupId() != num {
		t.Errorf("re-attach = %v (%v), want %d", reattached.GetMappingGroupId(), err, num)
	}

	// List shows the set; delete detaches the key and returns the prior doc.
	list, err := client.ListScimMappingGroups(ctx, &dbpb.ListScimMappingGroupsRequest{})
	if err != nil || len(list.GetGroups()) != 1 {
		t.Fatalf("list = %v (%v), want 1 group", list.GetGroups(), err)
	}
	deleted, err := client.DeleteScimMappingGroup(ctx, &dbpb.DeleteScimMappingGroupRequest{Id: id})
	if err != nil || deleted.GetName() != "corp-renamed" {
		t.Fatalf("delete = %v (%v), want corp-renamed", deleted.GetName(), err)
	}
	after, err := client.GetScimKey(ctx, &dbpb.GetScimKeyRequest{Id: key.GetId()})
	if err != nil || after.GetMappingGroupId() != 0 {
		t.Errorf("key after set delete = %d (%v), want detached", after.GetMappingGroupId(), err)
	}
	if _, err := client.GetScimMappingGroup(ctx, &dbpb.GetScimMappingGroupRequest{Id: id}); status.Code(err) != codes.NotFound {
		t.Errorf("get after delete code = %v, want NotFound", status.Code(err))
	}
	// Recreating the SAME name must work (hard delete freed the unique index).
	if _, err := client.CreateScimMappingGroup(ctx, &dbpb.CreateScimMappingGroupRequest{Name: "corp-renamed"}); err != nil {
		t.Errorf("recreate same name: %v, want no error", err)
	}
}
