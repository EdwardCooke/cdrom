package api

import (
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"testing"

	"google.golang.org/grpc/codes"

	"cdrom/internal/audit"
	"cdrom/internal/auth"
)

// fakeScimMappingGroup is a stub ScimMappingGroupClient recording calls.
type fakeScimMappingGroup struct {
	createdName, createdDesc                         string
	createdEntries                                   []ScimMappingEntry
	updatedID                                        int64
	updated                                          UpdateScimMappingGroupFields
	deletedID                                        int64
	list                                             []ScimMappingGroupResult
	createErr, getErr, listErr, updateErr, deleteErr error
}

func (f *fakeScimMappingGroup) Create(_ context.Context, name, description string, entries []ScimMappingEntry) (*ScimMappingGroupResult, error) {
	f.createdName, f.createdDesc, f.createdEntries = name, description, entries
	if f.createErr != nil {
		return nil, f.createErr
	}
	return &ScimMappingGroupResult{Identifier: 42, Name: name, Description: description, Entries: entries, CreatedAt: "2026-11-01T00:00:00Z"}, nil
}

func (f *fakeScimMappingGroup) Get(_ context.Context, id int64) (*ScimMappingGroupResult, error) {
	if f.getErr != nil {
		return nil, f.getErr
	}
	return &ScimMappingGroupResult{Identifier: id, Name: "corp", Entries: []ScimMappingEntry{{GroupNames: []string{"Admins"}, Targets: []string{"admin"}}}, CreatedAt: "2026-11-01T00:00:00Z"}, nil
}

func (f *fakeScimMappingGroup) List(_ context.Context) ([]ScimMappingGroupResult, error) {
	if f.listErr != nil {
		return nil, f.listErr
	}
	return f.list, nil
}

func (f *fakeScimMappingGroup) Update(_ context.Context, id int64, req UpdateScimMappingGroupFields) (*ScimMappingGroupResult, error) {
	f.updatedID, f.updated = id, req
	if f.updateErr != nil {
		return nil, f.updateErr
	}
	return &ScimMappingGroupResult{Identifier: id, Name: "corp", Entries: req.Entries, CreatedAt: "2026-11-01T00:00:00Z"}, nil
}

func (f *fakeScimMappingGroup) Delete(_ context.Context, id int64) (*ScimMappingGroupResult, error) {
	f.deletedID = id
	if f.deleteErr != nil {
		return nil, f.deleteErr
	}
	return &ScimMappingGroupResult{Identifier: id, Name: "corp", CreatedAt: "2026-11-01T00:00:00Z"}, nil
}

func scimMappingServer(t *testing.T, fm ScimMappingGroupClient, sink *recordingSink) *httptest.Server {
	t.Helper()
	srv := New(Clients{}, nil)
	srv.SetLogger(testLogger())
	if fm != nil {
		srv.SetScimMappingGroupClient(fm)
	}
	if sink != nil {
		srv.SetAudit(audit.NewRecorder(nil, sink, nil, slog.New(slog.NewTextHandler(io.Discard, nil))))
	}
	handler := srv.Handler()
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		r = r.WithContext(auth.WithUser(r.Context(), auth.User{Subject: "admin"}))
		handler.ServeHTTP(w, r)
	}))
	t.Cleanup(ts.Close)
	return ts
}

func TestScimMappingGroupEndpoints(t *testing.T) {
	fm := &fakeScimMappingGroup{}
	ts := scimMappingServer(t, fm, nil)

	// Create with entries (plural shape).
	code, body := doRequest(t, http.MethodPost, ts.URL+"/api/scim/mappings",
		`{"name":"corp","description":"Corporate","entries":[{"group_names":["Admins","Operators"],"targets":["admin","operator"]},{"group_names":["Reviewers"],"targets":["viewer"]}]}`)
	if code != http.StatusCreated {
		t.Fatalf("create = %d, want 201 (%s)", code, body)
	}
	if fm.createdName != "corp" || len(fm.createdEntries) != 2 || len(fm.createdEntries[0].GroupNames) != 2 || len(fm.createdEntries[0].Targets) != 2 {
		t.Errorf("created = %q/%v, want corp + 2 rules (first: 2 groups x 2 targets)", fm.createdName, fm.createdEntries)
	}
	// Validation: blank name, dup pair, blank target, no groups.
	for _, tc := range []struct{ label, body string }{
		{"blank name", `{"name":" ","entries":[]}`},
		{"dup pair", `{"name":"x","entries":[{"group_names":["G"],"targets":["admin"]},{"group_names":["G"],"targets":["admin"]}]}`},
		{"blank target", `{"name":"x","entries":[{"group_names":["G"],"targets":[""]}]}`},
		{"no groups", `{"name":"x","entries":[{"group_names":[],"targets":["admin"]}]}`},
	} {
		if code, _ := doRequest(t, http.MethodPost, ts.URL+"/api/scim/mappings", tc.body); code != http.StatusBadRequest {
			t.Errorf("%s: create = %d, want 400", tc.label, code)
		}
	}
	// Get + list.
	if code, _ := doRequest(t, http.MethodGet, ts.URL+"/api/scim/mappings/42", ""); code != http.StatusOK {
		t.Errorf("get = %d, want 200", code)
	}
	fm.list = []ScimMappingGroupResult{{Identifier: 42, Name: "corp"}}
	if code, body := doRequest(t, http.MethodGet, ts.URL+"/api/scim/mappings", ""); code != http.StatusOK || len(body) == 0 {
		t.Errorf("list = %d/%s, want 200 non-empty", code, body)
	}
	// Update replaces entries wholesale.
	code, _ = doRequest(t, http.MethodPatch, ts.URL+"/api/scim/mappings/42",
		`{"entries":[{"group_names":["Only"],"targets":["operator"]}]}`)
	if code != http.StatusOK || len(fm.updated.Entries) != 1 || len(fm.updated.Entries[0].Targets) != 1 || fm.updated.Entries[0].Targets[0] != "operator" {
		t.Errorf("update = %d entries=%v, want 1 operator entry", code, fm.updated.Entries)
	}
	// Delete.
	if code, _ := doRequest(t, http.MethodDelete, ts.URL+"/api/scim/mappings/42", ""); code != http.StatusOK || fm.deletedID != 42 {
		t.Errorf("delete = %d id=%d, want 200/42", code, fm.deletedID)
	}
	// Client errors map through.
	fm.getErr = &scimKeyError{code: codes.NotFound, msg: "gone"}
	if code, _ := doRequest(t, http.MethodGet, ts.URL+"/api/scim/mappings/9", ""); code != http.StatusNotFound {
		t.Errorf("get missing = %d, want 404", code)
	}
}

func TestScimMappingGroupEndpointsDisabled(t *testing.T) {
	ts := scimMappingServer(t, nil, nil)
	if code, _ := doRequest(t, http.MethodGet, ts.URL+"/api/scim/mappings", ""); code != http.StatusNotImplemented {
		t.Errorf("disabled list = %d, want 501", code)
	}
}

// TestScimKeyMappingAttachment checks the key create/PATCH mappingGroupId
// plumbing end to end through the fake client.
func TestScimKeyMappingAttachment(t *testing.T) {
	fk := &fakeScimKey{derivePlain: "k", deriveEnc: "e", derivePrefix: "kpfx1234"}
	ts := scimKeyServer(t, fk, auth.User{Subject: "admin"}, nil)
	code, body := doRequest(t, http.MethodPost, ts.URL+"/api/scim/keys", `{"description":"attached","mappingGroupId":42}`)
	if code != http.StatusCreated {
		t.Fatalf("create attached = %d (%s), want 201", code, body)
	}
	var created map[string]any
	if err := json.Unmarshal([]byte(body), &created); err != nil {
		t.Fatalf("decode create: %v", err)
	}
	// PATCH attach, then detach with null.
	code, _ = doRequest(t, http.MethodPatch, ts.URL+"/api/scim/keys/7", `{"mappingGroupId":42}`)
	if code != http.StatusOK || !fk.updated.HasMappingGroupID || fk.updated.MappingGroupID != 42 {
		t.Errorf("patch attach = %d fields=%+v, want HasMappingGroupID/42", code, fk.updated)
	}
	code, _ = doRequest(t, http.MethodPatch, ts.URL+"/api/scim/keys/7", `{"mappingGroupId":null}`)
	if code != http.StatusOK || !fk.updated.HasMappingGroupID || fk.updated.MappingGroupID != 0 {
		t.Errorf("patch detach = %d fields=%+v, want HasMappingGroupID/0", code, fk.updated)
	}
}
