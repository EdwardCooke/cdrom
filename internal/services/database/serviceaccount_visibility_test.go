package database

import (
	"context"
	"testing"

	dbpb "cdrom/internal/gen/cdrom/db/v1"
)

// TestServiceAccountListingVisibility checks the include_deleted flag on the
// service-account LIST: regular listings hide tombstoned accounts; the opt-in
// view returns them flagged. This mirrors TestIDPUserListingVisibility for
// service accounts (F-26).
func TestServiceAccountListingVisibility(t *testing.T) {
	client := startServer(t)
	ctx := context.Background()

	newAccount := func(login string) string {
		t.Helper()
		acc, err := client.CreateServiceAccount(ctx, &dbpb.CreateServiceAccountRequest{
			Account: &dbpb.ServiceAccount{LoginName: login, DisplayName: login, CreatedBy: "test"},
			Keys: []*dbpb.ServiceAccountKey{
				{Slot: 1, KeyHash: "h1", KeyPrefix: "p1"},
				{Slot: 2, KeyHash: "h2", KeyPrefix: "p2"},
			},
		})
		if err != nil {
			t.Fatalf("CreateServiceAccount %s: %v", login, err)
		}
		return acc.GetId()
	}

	live := newAccount("visible-sa")
	ghost := newAccount("ghost-sa")

	if _, err := client.DeleteServiceAccount(ctx, &dbpb.DeleteServiceAccountRequest{Id: ghost}); err != nil {
		t.Fatalf("DeleteServiceAccount ghost: %v", err)
	}

	// Regular listing: only the living account.
	living, err := client.ListServiceAccounts(ctx, &dbpb.ListServiceAccountsRequest{})
	if err != nil {
		t.Fatalf("ListServiceAccounts: %v", err)
	}
	if len(living.GetAccounts()) != 1 || living.GetAccounts()[0].GetId() != live {
		t.Fatalf("living list = %d accounts, want only the live one", len(living.GetAccounts()))
	}

	// Opt-in listing: both, ghost flagged with its tombstone.
	all, err := client.ListServiceAccounts(ctx, &dbpb.ListServiceAccountsRequest{IncludeDeleted: true})
	if err != nil {
		t.Fatalf("ListServiceAccounts include_deleted: %v", err)
	}
	if len(all.GetAccounts()) != 2 {
		t.Fatalf("all list = %d accounts, want 2 (live + ghost)", len(all.GetAccounts()))
	}
	var foundGhost bool
	for _, a := range all.GetAccounts() {
		if a.GetId() == ghost {
			foundGhost = true
			if a.GetDeletedAt() == nil {
				t.Errorf("ghost lacks the tombstone flag")
			}
		}
	}
	if !foundGhost {
		t.Fatalf("ghost missing from include_deleted listing")
	}

	// Get with include_deleted returns the tombstoned account.
	got, err := client.GetServiceAccount(ctx, &dbpb.GetServiceAccountRequest{Id: ghost, IncludeDeleted: true})
	if err != nil {
		t.Fatalf("GetServiceAccount include_deleted: %v", err)
	}
	if got.GetDeletedAt() == nil {
		t.Errorf("get ghost lacks the tombstone flag")
	}

	// Delete is idempotent: a second delete returns the account unchanged.
	again, err := client.DeleteServiceAccount(ctx, &dbpb.DeleteServiceAccountRequest{Id: ghost})
	if err != nil {
		t.Fatalf("second DeleteServiceAccount (idempotency): %v", err)
	}
	if again.GetId() != ghost {
		t.Errorf("second delete returned %q, want %q", again.GetId(), ghost)
	}
}
