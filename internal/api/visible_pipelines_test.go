package api

import (
	"context"
	"net/http"
	"net/http/httptest"
	"testing"

	"google.golang.org/grpc"

	"cdrom/internal/auth"
	"cdrom/internal/authz"
	dbpb "cdrom/internal/gen/cdrom/db/v1"
)

// recordingDatabase captures the pipeline_ids the list/overview handlers
// pass through, so the test can assert the visible-pipeline filter.
type recordingDatabase struct {
	dbpb.DatabaseClient
	lastListReq *dbpb.ListPipelinesRequest
	lastOvReq   *dbpb.OverviewRequest
}

func (f *recordingDatabase) ListPipelines(_ context.Context, in *dbpb.ListPipelinesRequest, _ ...grpc.CallOption) (*dbpb.ListPipelinesResponse, error) {
	f.lastListReq = in
	return &dbpb.ListPipelinesResponse{Pipelines: []*dbpb.Pipeline{{Id: 10, Name: "mine"}}}, nil
}

func (f *recordingDatabase) Overview(_ context.Context, in *dbpb.OverviewRequest, _ ...grpc.CallOption) (*dbpb.OverviewResponse, error) {
	f.lastOvReq = in
	return &dbpb.OverviewResponse{}, nil
}

func TestScopedUserSeesFilteredCollections(t *testing.T) {
	roles := builtinTestRoles()
	for i := range roles {
		if roles[i].Name == authz.RoleOperator {
			roles[i].PipelineIDs = []int64{10}
		}
	}
	db := &recordingDatabase{}
	srv := New(Clients{Database: db}, nil)
	srv.SetAuthz(authz.New(&testRoleSource{
		roles:    roles,
		bindings: []authz.Binding{{PrincipalKind: "user", PrincipalID: "sc", RoleName: authz.RoleOperator}},
	}), true)
	handler := srv.Handler()
	do := func(path string) int {
		req := httptest.NewRequest(http.MethodGet, path, nil)
		req = req.WithContext(auth.WithUser(req.Context(), auth.User{Subject: "sc", UserID: "sc", Roles: []string{authz.RoleOperator}}))
		rec := httptest.NewRecorder()
		handler.ServeHTTP(rec, req)
		return rec.Code
	}
	// A scoped user gets 200 (not a blanket 403) with only pipeline 10.
	if code := do("/api/pipelines"); code != http.StatusOK {
		t.Fatalf("GET /api/pipelines = %d, want 200", code)
	}
	if len(db.lastListReq.GetPipelineIds()) != 1 || db.lastListReq.GetPipelineIds()[0] != 10 {
		t.Errorf("ListPipelines pipeline_ids = %v, want [10]", db.lastListReq.GetPipelineIds())
	}
	if code := do("/api/overview"); code != http.StatusOK {
		t.Fatalf("GET /api/overview = %d, want 200", code)
	}
	if !db.lastOvReq.GetRestricted() || len(db.lastOvReq.GetPipelineIds()) != 1 || db.lastOvReq.GetPipelineIds()[0] != 10 {
		t.Errorf("Overview req = %+v, want restricted [10]", db.lastOvReq)
	}
	// An unscoped viewer passes no restriction at all.
	db2 := &recordingDatabase{}
	srv2 := New(Clients{Database: db2}, nil)
	srv2.SetAuthz(authz.New(&testRoleSource{roles: builtinTestRoles()}), true)
	req := httptest.NewRequest(http.MethodGet, "/api/pipelines", nil)
	req = req.WithContext(auth.WithUser(req.Context(), auth.User{Subject: "v", Roles: []string{authz.RoleViewer}}))
	rec := httptest.NewRecorder()
	srv2.Handler().ServeHTTP(rec, req)
	if rec.Code != http.StatusOK || db2.lastListReq.GetPipelineIds() != nil {
		t.Errorf("unscoped viewer: code %d, pipeline_ids %v, want 200/nil", rec.Code, db2.lastListReq.GetPipelineIds())
	}
}
