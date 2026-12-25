package api

import (
	"net/http"

	"cdrom/internal/authz"
	dbpb "cdrom/internal/gen/cdrom/db/v1"
)

// overview returns the deployment board (pipeline × environment) in ONE
// response: the Database service aggregates the columns and classifies each
// cell server-side, so the UI makes a single request instead of one runs
// fetch per pipeline. Requires pipelines.can-view (the board is a roll-up of
// the pipelines list).
func (s *Server) overview(w http.ResponseWriter, r *http.Request) {
	if !s.requirePermission(w, r, authz.PermPipelinesView, authz.Resource{}) {
		return
	}
	resp, err := s.clients.Database.Overview(r.Context(), &dbpb.OverviewRequest{})
	if err != nil {
		grpcError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"environments": nonNil(resp.GetEnvironments()),
		"rows":         nonNil(resp.GetRows()),
	})
}
