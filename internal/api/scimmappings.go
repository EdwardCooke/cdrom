package api

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"

	"google.golang.org/grpc/status"

	"cdrom/internal/audit"
	"cdrom/internal/auth"
	"cdrom/internal/authz"

	dbpb "cdrom/internal/gen/cdrom/db/v1"
)

// ScimMappingGroupClient is the API's proxy to the SCIM mapping sets
// (F-28.5): named, data-driven translation tables from incoming SCIM group
// displayNames to Cdrom roles. The data
// plane speaks to the Database service directly — it owns the rows and the
// whole-set replace semantics. SCIM keys attach to a set by id; a key with
// no attachment uses group names as role names directly.
type ScimMappingGroupClient interface {
	// Create persists a new mapping set (name + whole entry list).
	Create(ctx context.Context, name, description string, entries []ScimMappingEntry) (*ScimMappingGroupResult, error)
	// Get returns one set with its entries. Unknown is NotFound.
	Get(ctx context.Context, id int64) (*ScimMappingGroupResult, error)
	// List returns all mapping sets, newest first.
	List(ctx context.Context) ([]ScimMappingGroupResult, error)
	// Update replaces a set wholesale: name/description apply only when
	// their Has* flags are set; entries become the whole truth.
	Update(ctx context.Context, id int64, req UpdateScimMappingGroupFields) (*ScimMappingGroupResult, error)
	// Delete removes a set and detaches its keys.
	Delete(ctx context.Context, id int64) (*ScimMappingGroupResult, error)
}

// ScimMappingEntry is one translation RULE: a set of incoming SCIM group
// displayNames (exact, case-sensitive) maps to a set of targets — each a
// role name. The rule expands to the cartesian product of
// group_names × targets.
type ScimMappingEntry struct {
	GroupNames []string `json:"group_names"`
	Targets    []string `json:"targets"`
}

// ScimMappingGroupResult is the public shape of a mapping set.
type ScimMappingGroupResult struct {
	Identifier  int64              `json:"identifier"`
	Name        string             `json:"name"`
	Description string             `json:"description"`
	Entries     []ScimMappingEntry `json:"entries"`
	CreatedAt   string             `json:"created_at"`
	UpdatedAt   string             `json:"updated_at,omitempty"`
}

// UpdateScimMappingGroupFields carries a partial edit of a mapping set.
// The Has* flags express INTENT (present = apply, absent = unchanged);
// Entries always replace the whole set.
type UpdateScimMappingGroupFields struct {
	Name           string
	HasName        bool
	Description    string
	HasDescription bool
	Entries        []ScimMappingEntry
}

// scimMappingGroupResult renders a proto mapping set as its public shape.
func scimMappingGroupResult(g *dbpb.ScimMappingGroup) *ScimMappingGroupResult {
	out := &ScimMappingGroupResult{
		Identifier:  g.GetId(),
		Name:        g.GetName(),
		Description: g.GetDescription(),
		Entries:     []ScimMappingEntry{},
	}
	for _, e := range g.GetEntries() {
		out.Entries = append(out.Entries, ScimMappingEntry{
			GroupNames: append([]string(nil), e.GetGroupNames()...),
			Targets:    append([]string(nil), e.GetTargets()...),
		})
	}
	if ts := g.GetCreatedAt(); ts != nil {
		out.CreatedAt = ts.AsTime().UTC().Format(time.RFC3339)
	}
	if ts := g.GetUpdatedAt(); ts != nil {
		out.UpdatedAt = ts.AsTime().UTC().Format(time.RFC3339)
	}
	return out
}

// grpcScimMappingGroupClient is the production client over the Database
// service.
type grpcScimMappingGroupClient struct {
	db dbpb.DatabaseClient
}

// NewScimMappingGroupClient returns the production client speaking to the
// Database service.
func NewScimMappingGroupClient(db dbpb.DatabaseClient) ScimMappingGroupClient {
	return &grpcScimMappingGroupClient{db: db}
}

func (c *grpcScimMappingGroupClient) Create(ctx context.Context, name, description string, entries []ScimMappingEntry) (*ScimMappingGroupResult, error) {
	pbEntries := make([]*dbpb.ScimMappingEntry, 0, len(entries))
	for _, e := range entries {
		pbEntries = append(pbEntries, &dbpb.ScimMappingEntry{GroupNames: e.GroupNames, Targets: e.Targets})
	}
	resp, err := c.db.CreateScimMappingGroup(ctx, &dbpb.CreateScimMappingGroupRequest{
		Name: name, Description: description, Entries: pbEntries,
	})
	if err != nil {
		return nil, &scimKeyError{code: status.Code(err), msg: status.Convert(err).Message()}
	}
	return scimMappingGroupResult(resp), nil
}

func (c *grpcScimMappingGroupClient) Get(ctx context.Context, id int64) (*ScimMappingGroupResult, error) {
	resp, err := c.db.GetScimMappingGroup(ctx, &dbpb.GetScimMappingGroupRequest{Id: id})
	if err != nil {
		return nil, &scimKeyError{code: status.Code(err), msg: status.Convert(err).Message()}
	}
	return scimMappingGroupResult(resp), nil
}

func (c *grpcScimMappingGroupClient) List(ctx context.Context) ([]ScimMappingGroupResult, error) {
	resp, err := c.db.ListScimMappingGroups(ctx, &dbpb.ListScimMappingGroupsRequest{})
	if err != nil {
		return nil, &scimKeyError{code: status.Code(err), msg: status.Convert(err).Message()}
	}
	out := make([]ScimMappingGroupResult, 0, len(resp.GetGroups()))
	for _, g := range resp.GetGroups() {
		out = append(out, *scimMappingGroupResult(g))
	}
	return out, nil
}

func (c *grpcScimMappingGroupClient) Update(ctx context.Context, id int64, req UpdateScimMappingGroupFields) (*ScimMappingGroupResult, error) {
	pb := &dbpb.UpdateScimMappingGroupRequest{
		Id:             id,
		Name:           req.Name,
		HasName:        req.HasName,
		Description:    req.Description,
		HasDescription: req.HasDescription,
	}
	for _, e := range req.Entries {
		pb.Entries = append(pb.Entries, &dbpb.ScimMappingEntry{GroupNames: e.GroupNames, Targets: e.Targets})
	}
	resp, err := c.db.UpdateScimMappingGroup(ctx, pb)
	if err != nil {
		return nil, &scimKeyError{code: status.Code(err), msg: status.Convert(err).Message()}
	}
	return scimMappingGroupResult(resp), nil
}

func (c *grpcScimMappingGroupClient) Delete(ctx context.Context, id int64) (*ScimMappingGroupResult, error) {
	resp, err := c.db.DeleteScimMappingGroup(ctx, &dbpb.DeleteScimMappingGroupRequest{Id: id})
	if err != nil {
		return nil, &scimKeyError{code: status.Code(err), msg: status.Convert(err).Message()}
	}
	return scimMappingGroupResult(resp), nil
}

// ---------------------------------------------------------------------------
// Handlers
// ---------------------------------------------------------------------------

// requireScimMappingGroup reports whether the mapping-group client is wired.
func (s *Server) requireScimMappingGroup(w http.ResponseWriter) bool {
	if s.scimMappingGroups == nil {
		httpError(w, http.StatusNotImplemented, "scim mapping groups are not enabled")
		return false
	}
	return true
}

// decodeScimMappingEntries validates a JSON entry list: each rule needs at
// least one non-blank group name and one non-blank target, with no
// duplicate (group, target) pairs across the set.
func decodeScimMappingEntries(raw json.RawMessage) ([]ScimMappingEntry, error) {
	var entries []ScimMappingEntry
	if err := json.Unmarshal(raw, &entries); err != nil {
		return nil, errors.New("entries must be an array of {group_names, targets}")
	}
	seen := map[[2]string]bool{}
	for _, e := range entries {
		if len(e.GroupNames) == 0 {
			return nil, errors.New("entry needs at least one group name")
		}
		if len(e.Targets) == 0 {
			return nil, errors.New("entry needs at least one target")
		}
		for _, gn := range e.GroupNames {
			if strings.TrimSpace(gn) == "" {
				return nil, errors.New("entry group name must be non-empty")
			}
		}
		for _, t := range e.Targets {
			if strings.TrimSpace(t) == "" {
				return nil, errors.New("entry target must be non-empty")
			}
		}
		for _, gn := range e.GroupNames {
			for _, t := range e.Targets {
				if seen[[2]string{gn, t}] {
					return nil, errors.New("duplicate pair for group " + gn + " -> " + t)
				}
				seen[[2]string{gn, t}] = true
			}
		}
	}
	return entries, nil
}

// createScimMappingGroup mints a named mapping set. Requires
// scim-mappings.can-create.
func (s *Server) createScimMappingGroup(w http.ResponseWriter, r *http.Request) {
	if !s.requireScimMappingGroup(w) {
		return
	}
	if !s.requirePermission(w, r, authz.PermScimMappingsCreate, authz.Resource{}) {
		return
	}
	var raw map[string]json.RawMessage
	if err := json.NewDecoder(r.Body).Decode(&raw); err != nil && !errors.Is(err, io.EOF) {
		httpError(w, http.StatusBadRequest, "invalid body: %v", err)
		return
	}
	var name, description string
	if v, ok := raw["name"]; ok {
		if err := json.Unmarshal(v, &name); err != nil {
			httpError(w, http.StatusBadRequest, "name must be a string")
			return
		}
	}
	if n := utf8.RuneCountInString(strings.TrimSpace(name)); n < 1 || n > 200 {
		httpError(w, http.StatusBadRequest, "name is required (1-200 characters)")
		return
	}
	if v, ok := raw["description"]; ok {
		if err := json.Unmarshal(v, &description); err != nil {
			httpError(w, http.StatusBadRequest, "description must be a string")
			return
		}
	}
	entries := []ScimMappingEntry{}
	if v, ok := raw["entries"]; ok {
		decoded, err := decodeScimMappingEntries(v)
		if err != nil {
			httpError(w, http.StatusBadRequest, "%v", err)
			return
		}
		entries = decoded
	}
	user := auth.UserFromContext(r.Context())
	result, err := s.scimMappingGroups.Create(r.Context(), strings.TrimSpace(name), description, entries)
	if err != nil {
		httpError(w, scimKeyStatus(err), "create scim mapping group: %v", err)
		return
	}
	s.recordAudit(r, audit.Event{
		Action:     audit.ActionScimMappingGroupCreate,
		TargetKind: audit.TargetScimMappingGroup,
		TargetID:   strconv.FormatInt(result.Identifier, 10),
		TargetName: result.Name,
		Outcome:    audit.OutcomeSuccess,
		Actor:      user.Subject,
		ActorKind:  scimKeyActorKind(user),
		NewValue:   auditJSON(map[string]any{"name": result.Name, "entries": result.Entries}),
	})
	writeJSON(w, http.StatusCreated, result)
}

// listScimMappingGroups returns all mapping sets, newest first. Requires
// scim-mappings.can-view.
func (s *Server) listScimMappingGroups(w http.ResponseWriter, r *http.Request) {
	if !s.requireScimMappingGroup(w) {
		return
	}
	if !s.requirePermission(w, r, authz.PermScimMappingsView, authz.Resource{}) {
		return
	}
	results, err := s.scimMappingGroups.List(r.Context())
	if err != nil {
		httpError(w, scimKeyStatus(err), "list scim mapping groups: %v", err)
		return
	}
	writeJSON(w, http.StatusOK, nonNil(results))
}

// getScimMappingGroup returns one mapping set with its entries. Requires
// scim-mappings.can-view.
func (s *Server) getScimMappingGroup(w http.ResponseWriter, r *http.Request) {
	if !s.requireScimMappingGroup(w) {
		return
	}
	if !s.requirePermission(w, r, authz.PermScimMappingsView, authz.Resource{}) {
		return
	}
	id, perr := parsePathID(r.PathValue("id"))
	if perr != nil {
		httpError(w, http.StatusBadRequest, "scim mapping group id is required")
		return
	}
	result, err := s.scimMappingGroups.Get(r.Context(), id)
	if err != nil {
		httpError(w, scimKeyStatus(err), "get scim mapping group: %v", err)
		return
	}
	writeJSON(w, http.StatusOK, result)
}

// updateScimMappingGroup replaces a set wholesale: name/description apply
// only when present; entries become the whole truth. Requires
// scim-mappings.can-edit.
func (s *Server) updateScimMappingGroup(w http.ResponseWriter, r *http.Request) {
	if !s.requireScimMappingGroup(w) {
		return
	}
	if !s.requirePermission(w, r, authz.PermScimMappingsEdit, authz.Resource{}) {
		return
	}
	id, perr := parsePathID(r.PathValue("id"))
	if perr != nil {
		httpError(w, http.StatusBadRequest, "scim mapping group id is required")
		return
	}
	var raw map[string]json.RawMessage
	if err := json.NewDecoder(r.Body).Decode(&raw); err != nil && !errors.Is(err, io.EOF) {
		httpError(w, http.StatusBadRequest, "invalid body: %v", err)
		return
	}
	fields := UpdateScimMappingGroupFields{Entries: []ScimMappingEntry{}}
	if v, ok := raw["name"]; ok {
		var name string
		if err := json.Unmarshal(v, &name); err != nil {
			httpError(w, http.StatusBadRequest, "name must be a string")
			return
		}
		if n := utf8.RuneCountInString(strings.TrimSpace(name)); n < 1 || n > 200 {
			httpError(w, http.StatusBadRequest, "name must be 1-200 characters")
			return
		}
		fields.Name = strings.TrimSpace(name)
		fields.HasName = true
	}
	if v, ok := raw["description"]; ok {
		var description string
		if err := json.Unmarshal(v, &description); err != nil {
			httpError(w, http.StatusBadRequest, "description must be a string")
			return
		}
		fields.Description = description
		fields.HasDescription = true
	}
	if v, ok := raw["entries"]; ok {
		decoded, err := decodeScimMappingEntries(v)
		if err != nil {
			httpError(w, http.StatusBadRequest, "%v", err)
			return
		}
		fields.Entries = decoded
	}
	user := auth.UserFromContext(r.Context())
	result, err := s.scimMappingGroups.Update(r.Context(), id, fields)
	if err != nil {
		httpError(w, scimKeyStatus(err), "update scim mapping group: %v", err)
		return
	}
	s.recordAudit(r, audit.Event{
		Action:     audit.ActionScimMappingGroupUpdate,
		TargetKind: audit.TargetScimMappingGroup,
		TargetID:   strconv.FormatInt(result.Identifier, 10),
		TargetName: result.Name,
		Outcome:    audit.OutcomeSuccess,
		Actor:      user.Subject,
		ActorKind:  scimKeyActorKind(user),
		NewValue:   auditJSON(map[string]any{"name": result.Name, "entries": result.Entries}),
	})
	writeJSON(w, http.StatusOK, result)
}

// deleteScimMappingGroup removes a set and detaches its keys. Requires
// scim-mappings.can-delete.
func (s *Server) deleteScimMappingGroup(w http.ResponseWriter, r *http.Request) {
	if !s.requireScimMappingGroup(w) {
		return
	}
	if !s.requirePermission(w, r, authz.PermScimMappingsDelete, authz.Resource{}) {
		return
	}
	id, perr := parsePathID(r.PathValue("id"))
	if perr != nil {
		httpError(w, http.StatusBadRequest, "scim mapping group id is required")
		return
	}
	user := auth.UserFromContext(r.Context())
	result, err := s.scimMappingGroups.Delete(r.Context(), id)
	if err != nil {
		httpError(w, scimKeyStatus(err), "delete scim mapping group: %v", err)
		return
	}
	s.recordAudit(r, audit.Event{
		Action:     audit.ActionScimMappingGroupDelete,
		TargetKind: audit.TargetScimMappingGroup,
		TargetID:   strconv.FormatInt(result.Identifier, 10),
		TargetName: result.Name,
		Outcome:    audit.OutcomeSuccess,
		Actor:      user.Subject,
		ActorKind:  scimKeyActorKind(user),
	})
	writeJSON(w, http.StatusOK, result)
}
