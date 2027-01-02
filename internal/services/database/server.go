package database

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"regexp"
	"slices"
	"sort"
	"strconv"
	"strings"
	"sync"
	"text/template"
	"time"

	"github.com/robfig/cron/v3"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/durationpb"
	"google.golang.org/protobuf/types/known/emptypb"
	"google.golang.org/protobuf/types/known/structpb"
	"google.golang.org/protobuf/types/known/timestamppb"
	"gorm.io/gorm"
	"gorm.io/gorm/clause"

	dbpb "cdrom/internal/gen/cdrom/db/v1"
	"cdrom/internal/metrics"
	"cdrom/internal/models"
)

// Server implements the cdrom.db.v1.Database gRPC service on top of a
// GORM database handle. It is the only component allowed to touch the
// storage backend; every other component reads and writes data through it.
type Server struct {
	dbpb.UnimplementedDatabaseServer
	db *gorm.DB
	// metrics records the Database service's Prometheus metrics (F-20): the
	// point-in-time gauges of the global state the database owns (the shared
	// event log's size, the pending queue's depth per group, and the durable
	// concurrency slots held per resource). It is nil when metrics are
	// disabled, in which case the refresh loop is not started.
	metrics *metrics.DatabaseMetrics
	// logger records the service's own operational events (nil-safe; defaults
	// to slog.Default when unwired). Historically the service stayed silent
	// (GORM's slog router owned its noise); the duplicate-delivery guard
	// (flake 2026-11-07) needs a voice — a declined start is otherwise
	// invisible, and invisibility is exactly what made the original flake
	// archaeological.
	logger *slog.Logger
	// limitsMu guards limitsCache and limitsAt (F-16). The concurrency limit
	// rules are loaded from the database and cached briefly so the scheduler's
	// dispatch path (which resolves a job's limits on every admission attempt)
	// does not issue a query per job. The cache is invalidated immediately when
	// a limit rule is created, updated, or deleted, and it also expires after
	// limitCacheTTL as a safety net (so a rule edited on another database
	// replica takes effect without a restart).
	limitsMu    sync.Mutex
	limitsCache *limitRules
	limitsAt    time.Time
}

// NewServer creates a Database gRPC server over db.
func NewServer(db *gorm.DB) *Server {
	return &Server{db: db}
}

// SetMetrics attaches the Database service's Prometheus metric set (F-20).
// When set (non-nil), the server starts a background loop that refreshes the
// global-state gauges (event-log size, queue depth, concurrency slots). When
// left nil (metrics disabled) the loop is not started.
func (s *Server) SetMetrics(m *metrics.DatabaseMetrics) {
	s.metrics = m
}

// SetLogger attaches the service's operational logger (defaults to
// slog.Default when unwired). Recording is nil-safe throughout.
func (s *Server) SetLogger(logger *slog.Logger) {
	if logger != nil {
		s.logger = logger
	}
}

// log returns the service's logger (never nil).
func (s *Server) log() *slog.Logger {
	if s.logger != nil {
		return s.logger
	}
	return slog.Default()
}

// ---------------------------------------------------------------------------
// Pipelines
// ---------------------------------------------------------------------------

func (s *Server) CreatePipeline(ctx context.Context, req *dbpb.CreatePipelineRequest) (*dbpb.Pipeline, error) {
	name := strings.TrimSpace(req.GetName())
	if name == "" {
		return nil, status.Error(codes.InvalidArgument, "pipeline name is required")
	}
	pipeline := &models.Pipeline{
		Name:        name,
		Description: req.GetDescription(),
		FailureMode: failureModeFromProto(req.GetFailureMode()),
		// A new pipeline starts at version 1 (F-11); each subsequent edit is
		// the next version.
		Version: 1,
		// The pipeline's triggers (F-09) are validated before anything is
		// persisted: a malformed trigger (a bad cron expression, a webhook
		// with no secret, a duplicate name) rejects the whole create, so a
		// pipeline is never saved with a trigger that could never fire.
		Triggers: triggersFromProto(req.GetTriggers()),
		// The pipeline's parameter declarations (F-10) are validated before
		// anything is persisted: a parameter with an empty or duplicate name
		// rejects the whole create, so a pipeline is never saved with a
		// parameter that could never be referenced unambiguously.
		Params: pipelineParamsFromProto(req.GetParams()),
		// The pipeline's named secrets (F-12) are validated before anything is
		// persisted: a secret with an empty or duplicate name rejects the whole
		// create. The encrypted value is opaque to the database service (the
		// API encrypted the plaintext before calling).
		Secrets: secretsFromProto(req.GetSecrets()),
		// The pipeline's concurrency keys (F-16): named, global locks that
		// serialize a run of this pipeline against runs of any other pipeline
		// that shares a key.
		ConcurrencyKeys: req.GetConcurrencyKeys(),
		// The pipeline's labels (F-29): a set of key/value pairs that label the
		// pipeline. They are combined with the labels of a run's other resources
		// onto the run's job instances.
		Labels: req.GetLabels(),
		// The pipeline's annotations (F-21.7): free-form key/value pairs used
		// only for UI searchability (they never affect behavior).
		Annotations: req.GetAnnotations(),
		// The pipeline's named variable sets (F-21.1.3): each is an inline
		// variables map. A job references a set by name in its variable_set_refs
		// list; at run creation the database service merges the referenced
		// sets' variables with the job's inline variables and denormalizes the
		// result onto each job instance.
		VariableSets: variableSetsFromProto(req.GetVariableSets()),
		// The pipeline's named secret sources (F-21.1.3 / F-12): each has a
		// kind, a path, and an audience. A variable references a source by name
		// (with a key); the API resolves the named source to a concrete value at
		// dispatch.
		SecretSources: secretSourcesFromProto(req.GetSecretSources()),
		// The pipeline's file-declared periodic-refresh policy (F-21.5.1,
		// spec.periodicRefresh): the steady-state cadence and/or the cron
		// expression. Validated at import time by the compiler; the database
		// stores them verbatim.
		PeriodicRefreshInterval: req.GetPeriodicRefreshInterval(),
		PeriodicRefreshSchedule: req.GetPeriodicRefreshSchedule(),
		// The per-pipeline admin gate (F-21.5.1): a create always carries the
		// importer's stated value (present ⇒ honor the file's cadence).
		PeriodicRefreshOverridesAllowed: ptrBool(req.GetPeriodicRefreshOverridesAllowed()),
		// The pipeline's named package references (F-21.6, spec.artifacts).
		Artifacts: packageArtifactsFromProto(req.GetArtifacts()),
		// Whether the pipeline starts disabled (no new runs until enabled).
		Disabled: req.GetDisabled(),
	}
	if err := validateTriggers(req.GetTriggers()); err != nil {
		return nil, status.Error(codes.InvalidArgument, err.Error())
	}
	if err := validateParams(req.GetParams()); err != nil {
		return nil, status.Error(codes.InvalidArgument, err.Error())
	}
	if err := validateSecrets(req.GetSecrets()); err != nil {
		return nil, status.Error(codes.InvalidArgument, err.Error())
	}
	if err := validateVariableSets(req.GetVariableSets()); err != nil {
		return nil, status.Error(codes.InvalidArgument, err.Error())
	}
	if err := validateSecretSources(req.GetSecretSources()); err != nil {
		return nil, status.Error(codes.InvalidArgument, err.Error())
	}
	if err := validatePackageArtifacts(req.GetArtifacts()); err != nil {
		return nil, status.Error(codes.InvalidArgument, err.Error())
	}
	// The pipeline's job definitions (F-08) are validated as a DAG before
	// anything is persisted: a cycle or an unknown key rejects the whole
	// create, so a pipeline is never saved in an unrunnable state.
	defs := jobDefinitionsFromProto(req.GetJobs())
	if err := validateJobDAG(req.GetJobs()); err != nil {
		return nil, status.Error(codes.InvalidArgument, err.Error())
	}
	// needsByIndex[i] carries the needs (keys) of defs[i] from the request, so
	// they can be resolved to depends_on ids (F-08) once the jobs are created
	// and their ids are known. The backend stores dependencies as ids; needs is
	// only the authoring form.
	needsByIndex := make([][]string, len(defs))
	for i, def := range req.GetJobs() {
		needsByIndex[i] = def.GetNeeds()
	}
	if err := s.db.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		if err := tx.Create(pipeline).Error; err != nil {
			if isUniqueViolation(err) {
				return status.Errorf(codes.AlreadyExists, "a pipeline named %q already exists", name)
			}
			return err
		}
		// The pipeline's labels (F-29) are written to the normalized Label table
		// (owner_type "pipeline"); the in-memory field is not a column.
		if err := replaceLabels(tx, models.LabelOwnerPipeline, pipeline.ID, req.GetLabels()); err != nil {
			return err
		}
		for i := range defs {
			def := &defs[i]
			def.PipelineID = pipeline.ID
			if err := tx.Create(def).Error; err != nil {
				return err
			}
			// The definition's labels (F-29) are written to the Label table
			// (owner_type "job_definition"); a run's instances combine them
			// with the labels of the run's other resources.
			if err := replaceLabels(tx, models.LabelOwnerJobDefinition, def.ID, def.Labels); err != nil {
				return err
			}
		}
		// Pass 2: now that all definition ids are known, resolve each
		// definition's needs (keys) to the ids of the definitions they
		// reference and store the result in depends_on (F-08).
		keyToID := keyToIDMap(defs)
		for i := range defs {
			if len(needsByIndex[i]) == 0 {
				continue
			}
			defs[i].DependsOn = resolveNeedsToDependsOn(needsByIndex[i], keyToID)
			if err := tx.Model(&models.JobDefinition{}).
				Where("id = ?", defs[i].ID).
				Select("DependsOn").
				Updates(&models.JobDefinition{DependsOn: defs[i].DependsOn}).Error; err != nil {
				return err
			}
		}
		// Every environment the definitions name must already exist (F-17):
		// environments are created first, then pipelines target them.
		if err := validateDefinitionEnvironments(tx, defs); err != nil {
			return err
		}
		// Snapshot the pipeline's definition as version 1 (F-11): the create
		// is the pipeline's first version, so a run of the pipeline is bound
		// to a version snapshot that can be re-executed or inspected. The
		// snapshot's pipeline-level labels (F-29) are written to the Label table
		// (owner_type "pipeline_version"); its job labels are captured in the
		// snapshot's JSON document.
		snapshot := snapshotPipelineVersion(pipeline, defs)
		if err := tx.Create(snapshot).Error; err != nil {
			return err
		}
		if err := replaceLabels(tx, models.LabelOwnerPipelineVersion, snapshot.ID, snapshot.Labels); err != nil {
			return err
		}
		return nil
	}); err != nil {
		return nil, grpcErr(err)
	}
	// The definitions were created in the transaction; attach them so the
	// response carries the pipeline's jobs (with their ids and denormalized
	// fields) back to the caller. needs is reconstructed from the resolved
	// depends_on so the response mirrors what the caller sent.
	pipeline.Jobs = defs
	return toProtoPipeline(pipeline), nil
}

func (s *Server) GetPipeline(ctx context.Context, req *dbpb.GetPipelineRequest) (*dbpb.Pipeline, error) {
	var pipeline models.Pipeline
	if err := s.db.WithContext(ctx).First(&pipeline, req.GetId()).Error; err != nil {
		return nil, grpcErr(err)
	}
	// Load the pipeline's job definitions so the response carries them (with
	// needs reconstructed from depends_on for display, F-08).
	defs, err := s.loadPipelineJobDefinitions(ctx, pipeline.ID)
	if err != nil {
		return nil, grpcErr(err)
	}
	pipeline.Jobs = defs
	// Hydrate the pipeline's and its job definitions' labels (F-29) from the Tag
	// table (the in-memory Labels fields are not columns).
	s.hydratePipelineLabels(ctx, &pipeline)
	return toProtoPipeline(&pipeline), nil
}

// ListPipelines lists pipelines, optionally restricted to those that carry at
// least one trigger of a given type (F-09). The scheduler's cron and event
// loops use the filter to fetch only the pipelines they act on. Triggers are
// stored as a JSON column, so the type filter is applied in Go (portable
// across SQLite and PostgreSQL) rather than in a driver-specific JSON query.
func (s *Server) ListPipelines(ctx context.Context, req *dbpb.ListPipelinesRequest) (*dbpb.ListPipelinesResponse, error) {
	query := s.db.WithContext(ctx).Model(&models.Pipeline{})
	// A restricted request (F-14) keeps only the caller's visible
	// pipelines; an empty list means the caller sees nothing.
	if req.GetRestricted() {
		if len(req.PipelineIds) == 0 {
			return &dbpb.ListPipelinesResponse{}, nil
		}
		query = query.Where("id IN ?", req.PipelineIds)
	}
	// When a label filter is requested (F-29), keep only the pipelines that carry
	// every one of the given key/value labels: the labels are stored normalized in
	// the Label table, so the match is a plain indexed query on the label rows.
	if len(req.GetLabels()) > 0 {
		ids, err := ownerIDsMatchingLabels(s.db.WithContext(ctx), models.LabelOwnerPipeline, req.GetLabels())
		if err != nil {
			return nil, grpcErr(err)
		}
		if len(ids) == 0 {
			// No pipeline carries the labels; return an empty result.
			return &dbpb.ListPipelinesResponse{}, nil
		}
		query = query.Where("id IN ?", ids)
	}
	var pipelines []models.Pipeline
	if err := query.Order("id").Find(&pipelines).Error; err != nil {
		return nil, grpcErr(err)
	}
	// When a trigger type is requested, keep only the pipelines that carry at
	// least one trigger of that type.
	if triggerType := req.GetTriggerType(); triggerType != dbpb.TriggerType_TRIGGER_TYPE_UNSPECIFIED {
		filtered := make([]models.Pipeline, 0, len(pipelines))
		for i := range pipelines {
			if pipelineHasTriggerType(&pipelines[i], triggerType) {
				filtered = append(filtered, pipelines[i])
			}
		}
		pipelines = filtered
	}
	response := &dbpb.ListPipelinesResponse{}
	for i := range pipelines {
		// Load each pipeline's job definitions so the response carries them
		// (with needs reconstructed from depends_on for display, F-08).
		defs, err := s.loadPipelineJobDefinitions(ctx, pipelines[i].ID)
		if err != nil {
			return nil, grpcErr(err)
		}
		pipelines[i].Jobs = defs
		// Hydrate the pipeline's and its job definitions' labels (F-29) from the
		// Label table.
		s.hydratePipelineLabels(ctx, &pipelines[i])
		response.Pipelines = append(response.Pipelines, toProtoPipeline(&pipelines[i]))
	}
	return response, nil
}

// pipelineHasTriggerType reports whether the pipeline carries at least one
// trigger of the given type (F-09).
func pipelineHasTriggerType(pipeline *models.Pipeline, triggerType dbpb.TriggerType) bool {
	for i := range pipeline.Triggers {
		if triggerTypeToProto(pipeline.Triggers[i].Type) == triggerType {
			return true
		}
	}
	return false
}

func (s *Server) UpdatePipeline(ctx context.Context, req *dbpb.UpdatePipelineRequest) (*dbpb.Pipeline, error) {
	var pipeline models.Pipeline
	if err := s.db.WithContext(ctx).First(&pipeline, req.GetId()).Error; err != nil {
		return nil, grpcErr(err)
	}
	// Every update is a new version (F-11): the pipeline's version is bumped
	// and a snapshot of the new definition is stored, so a run bound to the
	// previous version still reproduces the old definition.
	pipeline.Version++
	if req.GetName() != "" {
		name := strings.TrimSpace(req.GetName())
		if name == "" {
			return nil, status.Error(codes.InvalidArgument, "pipeline name is required")
		}
		pipeline.Name = name
	}
	// The description is replaced ONLY when the request carries it
	// (has_description): a partial update that does not mention it — e.g. the
	// lightweight rename door — must not wipe the stored description.
	if req.GetHasDescription() {
		pipeline.Description = req.GetDescription()
	}
	if req.GetFailureMode() != dbpb.FailureMode_FAILURE_MODE_UNSPECIFIED {
		pipeline.FailureMode = failureModeFromProto(req.GetFailureMode())
	}
	// When triggers are supplied (F-09) they replace the pipeline's existing
	// triggers: they are validated (unique names, kind-specific fields
	// present) before anything is persisted. When none are supplied the
	// pipeline's triggers are left unchanged.
	if req.GetTriggers() != nil {
		if err := validateTriggers(req.GetTriggers()); err != nil {
			return nil, status.Error(codes.InvalidArgument, err.Error())
		}
		pipeline.Triggers = triggersFromProto(req.GetTriggers())
	}
	// When parameters are supplied (F-10) they replace the pipeline's existing
	// parameter declarations: they are validated (unique, non-empty names)
	// before anything is persisted. When none are supplied the pipeline's
	// parameters are left unchanged.
	if req.GetParams() != nil {
		if err := validateParams(req.GetParams()); err != nil {
			return nil, status.Error(codes.InvalidArgument, err.Error())
		}
		pipeline.Params = pipelineParamsFromProto(req.GetParams())
	}
	// When secrets are supplied (F-12) they replace the pipeline's existing
	// secrets: they are validated (unique, non-empty names) before anything is
	// persisted. When none are supplied the pipeline's secrets are left
	// unchanged.
	if req.GetSecrets() != nil {
		if err := validateSecrets(req.GetSecrets()); err != nil {
			return nil, status.Error(codes.InvalidArgument, err.Error())
		}
		pipeline.Secrets = secretsFromProto(req.GetSecrets())
	}
	// When concurrency keys are supplied (F-16) they replace the pipeline's
	// existing concurrency keys. When none are supplied the pipeline's
	// concurrency keys are left unchanged.
	if req.GetConcurrencyKeys() != nil {
		pipeline.ConcurrencyKeys = req.GetConcurrencyKeys()
	}
	// When the request carries the labels (has_labels, F-29) they replace the
	// pipeline's existing labels. When absent the pipeline's labels are left
	// unchanged. A presence flag is required: proto3 maps lose presence over
	// the wire, so an empty map (clearing the set) decodes as nil.
	if req.GetHasLabels() {
		pipeline.Labels = req.GetLabels()
	}
	// When the request carries the disabled flag (has_disabled) it replaces
	// the pipeline's flag. When absent the flag is left unchanged, so a
	// partial update that does not mention it never flips it. A presence
	// flag is required: proto3 bools lose presence over the wire, so an
	// explicit false (re-enabling) decodes as indistinguishable from absent.
	if req.GetHasDisabled() {
		pipeline.Disabled = req.GetDisabled()
	}
	// When annotations are supplied (F-21.7) they replace the pipeline's
	// existing annotations. When none are supplied the pipeline's annotations
	// are left unchanged.
	if req.GetAnnotations() != nil {
		pipeline.Annotations = req.GetAnnotations()
	}
	// When variable sets are supplied (F-21.1.3) they replace the pipeline's
	// existing variable sets: they are validated (unique, non-empty names)
	// before anything is persisted. When none are supplied the pipeline's
	// variable sets are left unchanged.
	if req.GetVariableSets() != nil {
		if err := validateVariableSets(req.GetVariableSets()); err != nil {
			return nil, status.Error(codes.InvalidArgument, err.Error())
		}
		pipeline.VariableSets = variableSetsFromProto(req.GetVariableSets())
	}
	// When secret sources are supplied (F-21.1.3 / F-12) they replace the
	// pipeline's existing secret sources: they are validated (unique,
	// non-empty names) before anything is persisted. When none are supplied
	// the pipeline's secret sources are left unchanged.
	if req.GetSecretSources() != nil {
		if err := validateSecretSources(req.GetSecretSources()); err != nil {
			return nil, status.Error(codes.InvalidArgument, err.Error())
		}
		pipeline.SecretSources = secretSourcesFromProto(req.GetSecretSources())
	}
	// When the requester carries the file-declared periodic-refresh policy
	// (F-21.5.1 — a file import, or a JSON-schema update mentioning the
	// cadence; flagged by has_periodic_refresh) it REPLACES the pipeline's
	// policy (the values may be empty — removing the policy from the file
	// reverts the pipeline to the system default cadence) and the stated
	// gate value is applied. Without the flag the policy and the gate are
	// left untouched, so a partial update never touches them.
	if req.GetHasPeriodicRefresh() {
		pipeline.PeriodicRefreshInterval = req.GetPeriodicRefreshInterval()
		pipeline.PeriodicRefreshSchedule = req.GetPeriodicRefreshSchedule()
		pipeline.PeriodicRefreshOverridesAllowed = ptrBool(req.GetPeriodicRefreshOverridesAllowed())
	}
	// When the raw definition text arrives (F-21.5.1 — the sync routine's
	// re-import) it REPLACES the pipeline's stored source_file / source_hash
	// (the verbatim file + its content-hash change detector). Regular updates
	// omit it, leaving the stored file untouched.
	if req.GetSourceFile() != "" {
		pipeline.SourceFile = req.GetSourceFile()
		pipeline.SourceHash = req.GetSourceHash()
	}
	// When the requester carries the pipeline's package references (F-21.6 —
	// a file import or a JSON update mentioning them; flagged by
	// has_artifacts) they REPLACE the pipeline's existing references (an
	// empty list clears them). Without the flag the references are left
	// untouched, so a partial update never perturbs them.
	if req.GetHasArtifacts() {
		if err := validatePackageArtifacts(req.GetArtifacts()); err != nil {
			return nil, status.Error(codes.InvalidArgument, err.Error())
		}
		pipeline.Artifacts = packageArtifactsFromProto(req.GetArtifacts())
	}
	// When job definitions are supplied (F-08) they replace the pipeline's
	// existing job definitions: the old definitions are removed and the new
	// ones created, and the resulting DAG is validated for cycles and unknown
	// keys before anything is persisted. When none are supplied the pipeline's
	// job definitions are left unchanged.
	if req.GetJobs() != nil {
		defs := jobDefinitionsFromProto(req.GetJobs())
		if err := validateJobDAG(req.GetJobs()); err != nil {
			return nil, status.Error(codes.InvalidArgument, err.Error())
		}
		// needsByIndex[i] carries the needs (keys) of defs[i] from the request,
		// so they can be resolved to depends_on ids (F-08) once the jobs are
		// created and their ids are known.
		needsByIndex := make([][]string, len(defs))
		for i, def := range req.GetJobs() {
			needsByIndex[i] = def.GetNeeds()
		}
		if err := s.db.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
			if err := tx.Save(&pipeline).Error; err != nil {
				if isUniqueViolation(err) {
					return status.Errorf(codes.AlreadyExists, "a pipeline named %q already exists", pipeline.Name)
				}
				return err
			}
			// When the request carries the labels (has_labels, F-29) they
			// replace the pipeline's existing labels in the Label table;
			// when absent the pipeline's labels are left unchanged.
			if req.GetHasLabels() {
				if err := replaceLabels(tx, models.LabelOwnerPipeline, pipeline.ID, pipeline.Labels); err != nil {
					return err
				}
			}
			// The old DEFINITIONS are replaced wholesale: their labels are
			// removed under the definition owner type, then the new definitions
			// are created. Past RUN INSTANCES (job rows with a run_id) are
			// untouched — editing a pipeline never erases what a past run did
			// (nor the jobs a resumption (F-22) clones from).
			var oldDefIDs []uint
			if err := tx.Model(&models.JobDefinition{}).Where("pipeline_id = ?", pipeline.ID).Pluck("id", &oldDefIDs).Error; err != nil {
				return err
			}
			// HARD delete (unscoped): a replacement swaps the definitions
			// wholesale; a soft-deleted tombstone would ghost the (pipeline_id,
			// key) identity (the live-uniqueness index tolerates it, but the
			// row earns nothing here — the pipeline's history lives in the
			// version snapshots).
			if err := tx.Unscoped().Where("pipeline_id = ?", pipeline.ID).Delete(&models.JobDefinition{}).Error; err != nil {
				return err
			}
			if len(oldDefIDs) > 0 {
				if err := tx.Where("owner_type = ? AND owner_id IN ?", models.LabelOwnerJobDefinition, oldDefIDs).Delete(&models.Label{}).Error; err != nil {
					return err
				}
			}
			for i := range defs {
				def := &defs[i]
				def.PipelineID = pipeline.ID
				if err := tx.Create(def).Error; err != nil {
					return err
				}
				// The new definition's labels (F-29) are written to the Label
				// table (owner_type "job_definition").
				if err := replaceLabels(tx, models.LabelOwnerJobDefinition, def.ID, def.Labels); err != nil {
					return err
				}
			}
			// Pass 2: resolve each definition's needs (keys) to the ids of the
			// definitions they reference and store the result in depends_on
			// (F-08).
			keyToID := keyToIDMap(defs)
			for i := range defs {
				if len(needsByIndex[i]) == 0 {
					continue
				}
				defs[i].DependsOn = resolveNeedsToDependsOn(needsByIndex[i], keyToID)
				if err := tx.Model(&models.JobDefinition{}).
					Where("id = ?", defs[i].ID).
					Select("DependsOn").
					Updates(&models.JobDefinition{DependsOn: defs[i].DependsOn}).Error; err != nil {
					return err
				}
			}
			// Snapshot the new definition as the pipeline's new version
			// (F-11), atomically with the update. The snapshot's pipeline-level
			// labels (F-29) are written to the Label table (owner_type
			// "pipeline_version"); its job labels are captured in the snapshot's
			// JSON document.
			// Every environment the new definitions name must already exist
			// (F-17): environments are created first, then pipelines target
			// them.
			if err := validateDefinitionEnvironments(tx, defs); err != nil {
				return err
			}
			snapshot := snapshotPipelineVersion(&pipeline, defs)
			if err := tx.Create(snapshot).Error; err != nil {
				return err
			}
			if err := replaceLabels(tx, models.LabelOwnerPipelineVersion, snapshot.ID, snapshot.Labels); err != nil {
				return err
			}
			return nil
		}); err != nil {
			return nil, grpcErr(err)
		}
		pipeline.Jobs = defs
	} else {
		// No job definitions supplied: the pipeline's job definitions are
		// unchanged, so the new version's snapshot carries the pipeline's
		// current definitions.
		defs, err := s.loadPipelineJobDefinitions(ctx, pipeline.ID)
		if err != nil {
			return nil, grpcErr(err)
		}
		if err := s.db.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
			if err := tx.Save(&pipeline).Error; err != nil {
				if isUniqueViolation(err) {
					return status.Errorf(codes.AlreadyExists, "a pipeline named %q already exists", pipeline.Name)
				}
				return err
			}
			// When the request carries the labels (has_labels, F-29) they
			// replace the pipeline's existing labels in the Label table;
			// when absent the pipeline's labels are left unchanged.
			if req.GetHasLabels() {
				if err := replaceLabels(tx, models.LabelOwnerPipeline, pipeline.ID, pipeline.Labels); err != nil {
					return err
				}
			}
			// Snapshot the pipeline's current definition as the new version
			// (F-11); its pipeline-level labels (F-29) are written to the Tag
			// table (owner_type "pipeline_version").
			snapshot := snapshotPipelineVersion(&pipeline, defs)
			if err := tx.Create(snapshot).Error; err != nil {
				return err
			}
			if err := replaceLabels(tx, models.LabelOwnerPipelineVersion, snapshot.ID, snapshot.Labels); err != nil {
				return err
			}
			return nil
		}); err != nil {
			return nil, grpcErr(err)
		}
		pipeline.Jobs = defs
	}
	// Hydrate the pipeline's and its job definitions' labels (F-29) from the Tag
	// table so the response reflects the stored labels (whether or not this
	// update supplied them).
	s.hydratePipelineLabels(ctx, &pipeline)
	return toProtoPipeline(&pipeline), nil
}

// DeletePipeline soft-deletes a pipeline: it tombstones the pipeline row
// (gorm.Model's DeletedAt) and leaves its definitions, child jobs, runs, and
// version snapshots intact. GORM's automatic `deleted_at IS NULL` filter then
// hides the pipeline from ListPipelines / GetPipeline and every run-creation
// door (they all load the row first), so a deleted pipeline starts no new
// runs — but RestorePipeline can bring it back exactly as it was. Deleting an
// already-deleted (or missing) pipeline returns NotFound.
func (s *Server) DeletePipeline(ctx context.Context, req *dbpb.DeletePipelineRequest) (*emptypb.Empty, error) {
	result := s.db.WithContext(ctx).Delete(&models.Pipeline{}, req.GetId())
	if result.Error != nil {
		return nil, grpcErr(result.Error)
	}
	if result.RowsAffected == 0 {
		return nil, status.Error(codes.NotFound, "pipeline not found")
	}
	return &emptypb.Empty{}, nil
}

// RestorePipeline clears a soft-deleted pipeline's tombstone, making it
// visible and runnable again. Restoring a live (or missing) pipeline returns
// NotFound.
func (s *Server) RestorePipeline(ctx context.Context, req *dbpb.RestorePipelineRequest) (*dbpb.Pipeline, error) {
	var pipeline models.Pipeline
	// Unscoped: the tombstoned row is invisible to a scoped query.
	if err := s.db.WithContext(ctx).Unscoped().First(&pipeline, req.GetId()).Error; err != nil {
		return nil, grpcErr(err)
	}
	if pipeline.DeletedAt.Time.IsZero() {
		return nil, status.Error(codes.NotFound, "pipeline not found")
	}
	if err := s.db.WithContext(ctx).Unscoped().Model(&models.Pipeline{}).
		Where("id = ?", req.GetId()).
		Update("deleted_at", nil).Error; err != nil {
		return nil, grpcErr(err)
	}
	pipeline.DeletedAt = gorm.DeletedAt{}
	defs, err := s.loadPipelineJobDefinitions(ctx, pipeline.ID)
	if err != nil {
		return nil, grpcErr(err)
	}
	pipeline.Jobs = defs
	s.hydratePipelineLabels(ctx, &pipeline)
	return toProtoPipeline(&pipeline), nil
}

// GetDeletedPipeline fetches a soft-deleted pipeline by id (Unscoped), so the
// UI can show its name on the post-delete page. NotFound when the pipeline
// is live or does not exist.
func (s *Server) GetDeletedPipeline(ctx context.Context, req *dbpb.GetDeletedPipelineRequest) (*dbpb.Pipeline, error) {
	var pipeline models.Pipeline
	if err := s.db.WithContext(ctx).Unscoped().First(&pipeline, req.GetId()).Error; err != nil {
		return nil, grpcErr(err)
	}
	if pipeline.DeletedAt.Time.IsZero() {
		return nil, status.Error(codes.NotFound, "pipeline not found")
	}
	s.hydratePipelineLabels(ctx, &pipeline)
	return toProtoPipeline(&pipeline), nil
}

// ---------------------------------------------------------------------------
// Pipeline runs (F-07)
// ---------------------------------------------------------------------------

// CreateRun atomically creates a pipeline run (F-07) and one job instance per
// job definition in the pipeline. Each instance is a fresh Job row bound to
// the run (RunID) and the pipeline (PipelineID), carrying a snapshot of its
// definition's spec, target group, retry policy, and ignore-failed flag.
//
// Each instance's depends_on is remapped from the definition job ids to the
// new instance ids, so the run's internal dependencies (F-06) reference the
// run's own job instances rather than the pipeline's definitions. This is what
// makes two runs of the same pipeline independent: each run's instances
// depend on each other, not on the other run's instances.
//
// The whole operation runs in a single transaction, so a run is never created
// with a partial set of job instances. The run starts in the pending state;
// the scheduler's CreateRun RPC (which calls this) then drives the instances,
// and the scheduler's run-status loop derives the run's overall status from
// them.
// errPipelineDisabled is the refusal every run-creation door returns for a
// disabled pipeline: no NEW runs start (manual, trigger, resumption, or
// rerun). Runs already in flight are untouched — they finish normally.
func errPipelineDisabled(pipelineID uint) error {
	return status.Error(codes.FailedPrecondition,
		fmt.Sprintf("pipeline %d is disabled; enable it to start runs", pipelineID))
}

func (s *Server) CreateRun(ctx context.Context, req *dbpb.CreateRunRequest) (*dbpb.CreateRunResponse, error) {
	if req.GetPipelineId() == 0 {
		return nil, status.Error(codes.InvalidArgument, "pipeline_id is required")
	}
	pipelineID := uint(req.GetPipelineId())
	var pipeline models.Pipeline
	if err := s.db.WithContext(ctx).First(&pipeline, pipelineID).Error; err != nil {
		return nil, grpcErr(err)
	}
	if pipeline.Disabled {
		return nil, errPipelineDisabled(pipelineID)
	}
	// Hydrate the pipeline's labels (F-29) from the Label table: a run against the
	// current version combines them onto the run's job instances.
	pipeline.Labels = loadLabels(s.db.WithContext(ctx), models.LabelOwnerPipeline, pipelineID)
	// Pre-validate a requested version (F-11) before the transaction so a
	// missing version surfaces as InvalidArgument rather than being wrapped by
	// the transaction into an Internal error.
	if requested := int(req.GetPipelineVersion()); requested > 0 {
		var count int64
		if err := s.db.WithContext(ctx).Model(&models.PipelineVersion{}).
			Where("pipeline_id = ? AND version = ?", pipelineID, requested).
			Count(&count).Error; err != nil {
			return nil, grpcErr(err)
		}
		if count == 0 {
			return nil, status.Error(codes.InvalidArgument,
				fmt.Sprintf("pipeline %d has no version %d", pipelineID, requested))
		}
	}
	response := &dbpb.CreateRunResponse{}
	err := s.db.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		// The version the run executes (F-11): the specific version requested,
		// or the pipeline's current version when none is requested. It is
		// recorded on the run so the run is bound to the definition it
		// executed.
		pipelineVersion := pipeline.Version
		if requested := int(req.GetPipelineVersion()); requested > 0 {
			pipelineVersion = requested
		}
		// Release-name CONTINUITY (operator-driven re-runs): when the caller
		// asks for inheritance and supplies no name, the run adopts the most
		// recent NAMED run's release name — shipping the same thing again
		// keeps its label instead of becoming an anonymous "Unnamed run".
		// Restricted to MANUAL/operator triggers: scheduled, webhook, and
		// event triggers never inherit (a nightly build must not masquerade
		// as yesterday's release). Inside the transaction so the adopted name
		// commits atomically with the run.
		releaseName := req.GetReleaseName()
		if req.GetInheritReleaseName() && releaseName == "" && req.GetTrigger() == "manual" {
			var latestNamed models.PipelineRun
			err := tx.Where("pipeline_id = ? AND release_name <> ''", pipelineID).
				Order("id DESC").First(&latestNamed).Error
			if err == nil {
				releaseName = latestNamed.ReleaseName
			} else if !errors.Is(err, gorm.ErrRecordNotFound) {
				return err
			}
		}
		run := &models.PipelineRun{
			PipelineID:      pipelineID,
			PipelineVersion: pipelineVersion,
			Status:          models.RunStatusPending,
			Trigger:         req.GetTrigger(),
			TriggerName:     req.GetTrigger(),
			Params:          req.GetParams(),
			// The run's free-form release label (verbatim; an annotation,
			// not an identity — no uniqueness, no validation beyond the
			// caller's own trimming).
			ReleaseName: releaseName,
		}
		// The version the run's job instances are created from (F-11): the
		// specific version requested (a re-run of an old run reproduces that
		// version's definition), or 0 for the pipeline's current definitions.
		createdRun, instances, err := s.createRunAndInstances(ctx, tx, &pipeline, run, int(req.GetPipelineVersion()))
		if err != nil {
			return err
		}
		response.Run = toProtoRun(createdRun)
		for i := range instances {
			response.Jobs = append(response.Jobs, toProtoJob(&instances[i]))
		}
		return nil
	})
	if err != nil {
		return nil, grpcErr(err)
	}
	return response, nil
}

// PreviousSuccessfulRun returns the LATEST run of a pipeline whose status is
// succeeded and which is not rollback-origin (restores_run_id IS NULL) (F-22):
// the anchor a resumption restores TO. A rollback-origin run is excluded so a
// rollback never rolls back to a rollback (stepping sideways instead of back).
// NotFound when the pipeline has no such run (nothing to restore to — e.g.
// the first-ever deploy).
func (s *Server) PreviousSuccessfulRun(ctx context.Context, req *dbpb.PreviousSuccessfulRunRequest) (*dbpb.PipelineRun, error) {
	if req.GetPipelineId() == 0 {
		return nil, status.Error(codes.InvalidArgument, "pipeline_id is required")
	}
	var run models.PipelineRun
	err := s.db.WithContext(ctx).
		Where("pipeline_id = ? AND status = ? AND restores_run_id IS NULL", req.GetPipelineId(), models.RunStatusSucceeded).
		Order("id DESC").
		First(&run).Error
	if err != nil {
		if errors.Is(err, gorm.ErrRecordNotFound) {
			return nil, status.Error(codes.NotFound,
				fmt.Sprintf("pipeline %d has no successful run to restore to", req.GetPipelineId()))
		}
		return nil, grpcErr(err)
	}
	return toProtoRun(&run), nil
}

// LatestRollbackRun returns the MOST RECENT rollback-origin run of a pipeline
// (trigger "rollback") (F-22): the API's restoration cooldown compares its
// start time against now−cooldown to suppress a flapping pipeline. NotFound
// when the pipeline has no rollback-origin run.
func (s *Server) LatestRollbackRun(ctx context.Context, req *dbpb.LatestRollbackRunRequest) (*dbpb.PipelineRun, error) {
	if req.GetPipelineId() == 0 {
		return nil, status.Error(codes.InvalidArgument, "pipeline_id is required")
	}
	var run models.PipelineRun
	err := s.db.WithContext(ctx).
		Where("pipeline_id = ? AND trigger = ?", req.GetPipelineId(), "rollback").
		Order("id DESC").
		First(&run).Error
	if err != nil {
		if errors.Is(err, gorm.ErrRecordNotFound) {
			return nil, status.Error(codes.NotFound,
				fmt.Sprintf("pipeline %d has no rollback run", req.GetPipelineId()))
		}
		return nil, grpcErr(err)
	}
	return toProtoRun(&run), nil
}

// RestartRun spawns a RESUMPTION run (F-22): a new run bound to the anchor
// run's SNAPSHOT that re-executes the portion of the anchor's DAG downstream
// of the cut point and carries over everything upstream of it. Inside one
// transaction it clones the anchor run's job rows VERBATIM (spec, params,
// secrets, variables, resolved artifacts, pre-rendered concurrency keys,
// combined labels — inheriting nothing from the pipeline definition or the
// world of today):
//
//   - the STRICT ancestor closure of the cut point (walked up the anchor's
//     depends_on edges) becomes terminal CARRY-OVER clones replicating the
//     anchor's real outcomes (succeeded OR skipped, with outputs, step
//     results, attempts, and timestamps copied);
//   - the cut point and its descendants become FRESH pending clones (attempt
//     reset, lifecycle/transient state cleared) that flow through the normal
//     dispatch path (the caller drives them).
//
// Every clone records restores_job_id (the anchor job it replicates); the new
// run records restores_run_id (the anchor) and trigger "rollback" (making it
// rollback-origin: excluded from anchor selection and exempt from a manual
// environment's proceed hold). The cut point is named by the anchor's stable
// job key (F-08) and must exist among the anchor's jobs (NotFound otherwise);
// the anchor must be a succeeded run (FailedPrecondition otherwise).
func (s *Server) RestartRun(ctx context.Context, req *dbpb.RestartRunRequest) (*dbpb.RestartRunResponse, error) {
	anchorID := uint(req.GetAnchorRunId())
	if anchorID == 0 {
		return nil, status.Error(codes.InvalidArgument, "anchor_run_id is required")
	}
	if req.GetFromJobKey() == "" {
		return nil, status.Error(codes.InvalidArgument, "from_job_key is required")
	}
	var anchor models.PipelineRun
	if err := s.db.WithContext(ctx).First(&anchor, anchorID).Error; err != nil {
		return nil, grpcErr(err)
	}
	// A disabled pipeline starts no new runs — a resumption is a new run.
	var anchorPipeline models.Pipeline
	if err := s.db.WithContext(ctx).First(&anchorPipeline, anchor.PipelineID).Error; err != nil {
		return nil, grpcErr(err)
	}
	if anchorPipeline.Disabled {
		return nil, errPipelineDisabled(anchor.PipelineID)
	}
	if anchor.Status != models.RunStatusSucceeded {
		return nil, status.Error(codes.FailedPrecondition,
			fmt.Sprintf("anchor run %d is not succeeded (it is %s); only a successful run can be restored", anchorID, anchor.Status))
	}
	var anchorJobs []models.Job
	if err := s.db.WithContext(ctx).Where("run_id = ?", anchorID).Order("id").Find(&anchorJobs).Error; err != nil {
		return nil, grpcErr(err)
	}
	if len(anchorJobs) == 0 {
		return nil, status.Error(codes.FailedPrecondition, fmt.Sprintf("anchor run %d has no jobs", anchorID))
	}
	anchorsByID := make(map[uint]*models.Job, len(anchorJobs))
	anchorsByKey := make(map[string]uint, len(anchorJobs))
	for i := range anchorJobs {
		anchorsByID[anchorJobs[i].ID] = &anchorJobs[i]
		if anchorJobs[i].Key != "" {
			anchorsByKey[anchorJobs[i].Key] = anchorJobs[i].ID
		}
	}
	// The cut point, located by its STABLE KEY (F-08) among the ANCHOR's jobs
	// (renamed/removed jobs since the anchor fail loud rather than drifting).
	var cutPoint *models.Job
	for i := range anchorJobs {
		if anchorJobs[i].Key == req.GetFromJobKey() {
			cutPoint = &anchorJobs[i]
			break
		}
	}
	if cutPoint == nil {
		return nil, status.Error(codes.NotFound,
			fmt.Sprintf("cut point %q not found among the jobs of run #%d", req.GetFromJobKey(), anchorID))
	}
	// Parent edges (child -> parents), restricted to the anchor's own job set.
	// The dependency resolver clears DependsOn when it releases a job, so a
	// completed anchor's durable edges are normally in DependencyObservations.
	parents := make(map[uint][]uint, len(anchorJobs))
	for _, j := range anchorJobs {
		seen := make(map[uint]struct{}, len(j.DependsOn)+len(j.DependencyObservations))
		addParent := func(id uint) {
			if _, ok := anchorsByID[id]; !ok {
				return
			}
			if _, ok := seen[id]; ok {
				return
			}
			seen[id] = struct{}{}
			parents[j.ID] = append(parents[j.ID], id)
		}
		for _, pid := range j.DependsOn {
			addParent(pid)
		}
		for _, observation := range j.DependencyObservations {
			if pid, ok := anchorsByKey[observation.Key]; ok {
				addParent(pid)
			}
		}
	}
	// The STRICT ancestor closure of the cut point (iterated walk up the
	// parent edges): these jobs are carried over; the cut point itself and
	// everything downstream of it re-execute fresh.
	closure := make(map[uint]bool)
	stack := parents[cutPoint.ID]
	for len(stack) > 0 {
		id := stack[len(stack)-1]
		stack = stack[:len(stack)-1]
		if closure[id] {
			continue
		}
		closure[id] = true
		stack = append(stack, parents[id]...)
	}

	// The new run: bound to the anchor's version (F-11), carrying the anchor's
	// concrete params, resolved artifact snapshot, and source provenance — and
	// marked rollback-origin (trigger "rollback", restores_run_id = anchor).
	anchorPipelineID := anchor.PipelineID
	newRun := &models.PipelineRun{
		PipelineID:      anchor.PipelineID,
		PipelineVersion: anchor.PipelineVersion,
		Status:          models.RunStatusPending,
		Trigger:         "rollback",
		Params:          anchor.Params,
		SourceKind:      anchor.SourceKind,
		SourceReference: anchor.SourceReference,
		SourceVersion:   anchor.SourceVersion,
		SourceFileHash:  anchor.SourceFileHash,
		Artifacts:       anchor.Artifacts,
		RestoresRunID:   &anchorID,
	}

	response := &dbpb.RestartRunResponse{}
	oldToNew := make(map[uint]uint, len(anchorJobs))
	cloneOrig := make(map[uint]uint, len(anchorJobs)) // new id -> anchor id
	err := s.db.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		if err := tx.Create(newRun).Error; err != nil {
			return err
		}
		// Phase 1: clone every anchor job (depends_on unmapped yet).
		for ai := range anchorJobs {
			aj := &anchorJobs[ai]
			nj := *aj // value copy: snapshot fields (spec, params, secrets, …) transfer verbatim
			// Identity/lifecycle reset.
			nj.ID = 0
			nj.CreatedAt = time.Time{}
			nj.UpdatedAt = time.Time{}
			nj.DeletedAt = gorm.DeletedAt{}
			nj.RunID = &newRun.ID
			nj.PipelineID = &anchorPipelineID
			nj.DependsOn = nil // remapped in phase 2
			nj.ConcurrencyAdmitted = false
			nj.ConcurrencyAdmittedAt = nil
			nj.ApprovalMessage = ""
			nj.ApprovalRequestedAt = nil
			nj.ApprovalDecision = ""
			nj.ApprovalActor = ""
			nj.ApprovalDecidedAt = nil
			nj.ApprovalReason = ""
			// Origin identity: the clone speaks for the NEW run, not the
			// anchor — trigger type/name and upstream claims are overwritten
			// with the resumption's (the API stamps them onto the job token,
			// and the scheduler's manual-hold bypass keys off TriggerType).
			nj.TriggerType = "rollback"
			nj.TriggerName = ""
			nj.UpstreamClaims = nil
			aid := aj.ID
			nj.RestoresJobID = &aid
			if closure[aid] {
				// CARRY-OVER PREFIX (the strict ancestors of the cut point):
				// replicate the anchor's real terminal outcome — status
				// (succeeded OR skipped), attempt, timestamps, outputs, and
				// step results — so the resumption plays out the anchor's
				// graph physics exactly (a skipped feeder stays skipped).
				nj.Status = aj.Status
				nj.Attempt = aj.Attempt
				nj.StartedAt = aj.StartedAt
				nj.FinishedAt = aj.FinishedAt
				nj.StepResults = aj.StepResults
				nj.Outputs = aj.Outputs
				nj.CarriedOver = true
			} else {
				// FRESH SUFFIX (the cut point and everything downstream of it):
				// pending, first attempt, no prior results — it flows through
				// the normal dispatch path.
				nj.Status = models.JobStatusPending
				nj.Attempt = 1
				nj.StartedAt = nil
				nj.FinishedAt = nil
				nj.StepResults = nil
				nj.Outputs = nil
				nj.DependencyObservations = nil
				nj.CarriedOver = false
			}
			if err := tx.Create(&nj).Error; err != nil {
				return err
			}
			oldToNew[aj.ID] = nj.ID
			cloneOrig[nj.ID] = aj.ID
			// Combined labels (F-29): re-write the anchor job's COMBINED
			// SNAPSHOT under the new id (not recomputed from live resources —
			// the resumption trusts nothing from the world of today).
			if lbl := loadLabels(tx, models.LabelOwnerJob, aj.ID); len(lbl) > 0 {
				nj.Labels = lbl
				if err := replaceLabels(tx, models.LabelOwnerJob, nj.ID, lbl); err != nil {
					return err
				}
			}
		}
		// Phase 2: remap every clone's depends_on to the NEW instance ids (a
		// run's internal dependencies reference the run's own instances, F-06).
		for newID, origID := range cloneOrig {
			if len(parents[origID]) == 0 {
				continue
			}
			deps := make([]uint, 0, len(parents[origID]))
			for _, pid := range parents[origID] {
				if nid, ok := oldToNew[pid]; ok {
					deps = append(deps, nid)
				}
			}
			if err := tx.Model(&models.Job{}).Where("id = ?", newID).
				Select("DependsOn").Updates(&models.Job{DependsOn: deps}).Error; err != nil {
				return err
			}
		}
		return nil
	})
	if err != nil {
		return nil, grpcErr(err)
	}
	response.Run = toProtoRun(newRun)
	for _, aj := range anchorJobs {
		var clone models.Job
		if err := s.db.WithContext(ctx).First(&clone, oldToNew[aj.ID]).Error; err != nil {
			return nil, grpcErr(err)
		}
		clone.Labels = loadLabels(s.db.WithContext(ctx), models.LabelOwnerJob, clone.ID)
		response.Jobs = append(response.Jobs, toProtoJob(&clone))
	}
	return response, nil
}

// createRunAndInstances creates a pipeline run row and one job instance per
// job definition in the pipeline, inside the caller's transaction (F-07).
// Each instance is a fresh Job row bound to the run (RunID) and the pipeline
// (PipelineID), carrying a snapshot of its definition's spec, target group,
// retry policy, and ignore-failed flag. Each instance's depends_on is remapped
// from the definition job ids to the new instance ids, so the run's internal
// dependencies (F-06) reference the run's own job instances rather than the
// pipeline's definitions.
//
// The run row is created first so the job instances can reference it. The
// caller is responsible for committing (or rolling back) the transaction.
// runDefinition is the source a run's job instances are created from (F-11):
// either the pipeline's current job definitions (a run against the current
// version) or a version snapshot's job definitions (a run against a specific
// version, e.g. a re-run of an old run). It carries the definition's failure
// mode (used to default a job that sets none) and, for a version snapshot, the
// needs (keys) of each definition so the run's internal dependencies can be
// remapped from keys to the run's own instance ids.
type runDefinition struct {
	// jobs are the job definitions the run's instances are created from.
	jobs []models.Job
	// failureMode is the definition's default failure mode (the pipeline's
	// FailureMode for the current version, or the snapshot's for a specific
	// version).
	failureMode models.FailureMode
	// params are the definition's parameter declarations (F-10): the
	// pipeline's Params for the current version, or the snapshot's Params for a
	// specific version. A run's concrete parameter values are computed from
	// these.
	params []models.Parameter
	// secrets are the definition's named secrets (F-12): the pipeline's
	// Secrets for the current version, or the snapshot's Secrets for a specific
	// version. They are denormalized (as ciphertext) onto every job instance so
	// the API can decrypt them and hand the plaintext to the execution target.
	secrets []models.Secret
	// concurrencyKeys are the pipeline's concurrency keys (F-16): the
	// pipeline's ConcurrencyKeys for the current version, or the snapshot's for
	// a specific version. They are denormalized (unioned with each job's own
	// keys from its spec) onto every job instance so the scheduler's admission
	// gate can hold them while the job is admitted.
	concurrencyKeys []string
	// pipelineLabels are the pipeline's labels (F-29): the pipeline's Labels for the
	// current version, or the snapshot's Labels for a specific version. They are
	// combined with each job's own labels and the labels of the job's environment
	// and agent group onto every job instance (see runBaseLabels).
	pipelineLabels map[string]string
	// variableSets are the pipeline's named variable sets (F-21.1.3): the
	// pipeline's VariableSets for the current version, or the snapshot's for a
	// specific version. A job references a set by name in its VariableSetRefs;
	// at run creation the referenced sets' variables are merged with the job's
	// inline variables and denormalized onto the job instance.
	variableSets []models.VariableSet
	// artifacts are the pipeline's named package references (F-21.6,
	// spec.artifacts): the pipeline's Artifacts for the current version, or
	// the snapshot's for a specific version. At run creation each reference
	// is resolved against the package registry and the resolution is recorded
	// on the run (a per-run snapshot) and denormalized onto every job
	// instance.
	artifacts []models.PackageArtifact
	// secretSources are the pipeline's named secret sources (F-21.1.3 / F-12):
	// the pipeline's SecretSources for the current version, or the snapshot's
	// for a specific version. A job's sourced variables reference a source by
	// name; the API resolves the named source to a concrete value at dispatch.
	secretSources []models.SecretSource
	// needsByIndex[i] carries the needs (keys) of jobs[i] (F-08); non-nil only
	// for a version snapshot, where the needs are keys that must be resolved to
	// the run's instance ids. For the current version the needs are already
	// resolved to depends_on ids on the definitions, so this is nil.
	needsByIndex [][]string
}

// createRunAndInstances creates a pipeline run row and one job instance per
// job definition, inside the caller's transaction (F-07). The definitions the
// instances are created from are selected by requestedVersion (F-11): 0 uses
// the pipeline's current job definitions (a run against the current version),
// while a specific version uses that version's snapshot (a re-run of an old
// run reproduces the old definition). Each instance is a fresh Job row bound
// to the run (RunID) and the pipeline (PipelineID), carrying a snapshot of its
// definition's spec, target group, retry policy, and ignore-failed flag.
//
// Each instance's dependencies are remapped to the run's own instance ids, so
// the run's internal dependencies (F-06) reference the run's own job
// instances rather than the pipeline's definitions. This is what makes two
// runs of the same pipeline independent: each run's instances depend on each
// other, not on the other run's instances.
//
// The run row is created first so the job instances can reference it. The
// caller is responsible for committing (or rolling back) the transaction.
func (s *Server) createRunAndInstances(ctx context.Context, tx *gorm.DB, pipeline *models.Pipeline, run *models.PipelineRun, requestedVersion int) (*models.PipelineRun, []models.Job, error) {
	// Kickoff provenance (F-21.5.1): a run of an externally-sourced pipeline
	// snaps the source's location and revision onto the run row, so "which
	// file, at which revision, produced this run?" stays answerable even
	// after the source is repointed or detached. The values reflect the
	// definition the run EXECUTES: the source's last successful sync (the
	// refresh-on-run hook, when it ran, has already settled the state — a
	// failed kickoff fetch leaves the last-good values in place). Missing
	// source/state rows (a UI-authored pipeline) leave the fields empty.
	var provSrc models.PipelineSource
	if err := tx.Where("pipeline_id = ?", pipeline.ID).First(&provSrc).Error; err == nil {
		var provState models.PipelineSourceState
		if err := tx.Where("pipeline_id = ?", pipeline.ID).First(&provState).Error; err == nil {
			run.SourceKind = provSrc.Kind
			run.SourceReference = provSrc.Reference
			run.SourceVersion = provState.LastVersion
			run.SourceFileHash = provState.FileHash
		}
	}
	if err := tx.Create(run).Error; err != nil {
		return nil, nil, err
	}
	pipelineID := run.PipelineID
	// Select the definition the run's instances are created from (F-11): the
	// pipeline's current job definitions for a run against the current version,
	// or the requested version's snapshot for a run against a specific version
	// (a re-run of an old run reproduces the old definition).
	def, err := s.runDefinitionFor(tx, pipeline, requestedVersion)
	if err != nil {
		return nil, nil, err
	}
	// The run's concrete parameter values (F-10): the values supplied for the
	// definition's parameters, a parameter not supplied falling back to its
	// default. They are denormalized onto every job instance so the execution
	// target can interpolate them into the job's spec (env, command, workdir)
	// before the job runs.
	runParams := runParamsFor(def.params, run.Params)
	// The run's resolved package snapshot (F-21.6): each of the definition's
	// spec.artifacts references is resolved AGAINST THE REGISTRY RECORDS NOW
	// (inside the run-creation transaction, so the snapshot commits atomically
	// with the run row). The snapshot maps reference name -> the winning
	// filing's DISPLAY NAME in the registry namespace — a run's jobs download
	// straight from the registry by that name (filed names are immutable, so
	// the pin is permanent; no per-run copying). A resolution failure ABORTS
	// run creation (a run is never created that cannot deliver its declared
	// packages).
	var artifactSnap map[string]string
	if len(def.artifacts) > 0 {
		artifactSnap, err = s.resolveRunPackages(tx, def.artifacts)
		if err != nil {
			return nil, nil, err
		}
		// Record the snapshot on the run row (persisted with the run — a run
		// always uses the version resolved when it started, F-01/F-11). The
		// run row was INSERTed above (before its id was known), so the snapshot
		// is persisted with a targeted UPDATE (a struct Updates so the JSON
		// serializer applies).
		run.Artifacts = artifactSnap
		if err := tx.Model(&models.PipelineRun{}).Where("id = ?", run.ID).
			Updates(&models.PipelineRun{Artifacts: artifactSnap}).Error; err != nil {
			return nil, nil, err
		}
	}
	// The run's concurrency keys are templatable (F-16): the pipeline's keys
	// and each job's own keys (from its spec) are rendered as Go templates
	// against the run's parameters and identity before they are denormalized
	// onto the job instances. The pipeline's keys are the same for every job
	// in the run, so they are rendered once; each job's own keys are rendered
	// per job (below). A key that references a parameter with no value fails
	// run creation (a run is never created with a concurrency key that could
	// not be resolved).
	keyData := concurrencyKeyData(runParams, int64(run.ID), int64(pipelineID), run.Trigger, run.TriggerName)
	pipelineKeys, err := renderConcurrencyKeys(def.concurrencyKeys, keyData)
	if err != nil {
		return nil, nil, err
	}
	// Pass 1: create every job instance (without depends_on yet) so all
	// instance ids are known, and record the key -> instance-id mapping used to
	// remap each instance's dependencies to the run's own instance ids (a
	// version snapshot's needs are keys, so the mapping is keyed by the job's
	// stable key, F-08).
	instances := make([]models.Job, 0, len(def.jobs))
	keyToInstanceID := make(map[string]uint, len(def.jobs))
	defToInstance := make(map[uint]uint, len(def.jobs))
	for i := range def.jobs {
		jobDef := &def.jobs[i]
		// ROUTABILITY GUARD (F-11 × F-17): a version snapshot may predate a
		// job gaining its environment / target group (definitions evolve; the
		// snapshot froze the OLDER shape). Such a job instantiates with NEITHER
		// routing target, and the dispatcher would queue it for an ephemeral
		// worker — a target this deployment may not have — stranding it pending
		// forever with no consumer. Fail the run CREATION loudly instead (the
		// transaction rolls back; nothing is stranded): the operator picks a
		// routable version or renames the pipeline. Guarded to VERSION-bound
		// runs: a current-version run's definitions are the live ones (edited
		// through the validating paths), so the guard never fires there.
		if requestedVersion > 0 && jobDef.Environment == "" && jobDef.TargetGroup == "" {
			return nil, nil, status.Errorf(codes.InvalidArgument,
				"version %d of pipeline %d is not routable: job %q has no environment or target group "+
					"(choose a version whose jobs target an environment or agent group)",
				requestedVersion, pipelineID, jobDef.Key)
		}
		job := &models.Job{
			PipelineID:  &pipelineID,
			RunID:       &run.ID,
			Key:         jobDef.Key,
			Name:        jobDef.Name,
			TargetGroup: jobDef.TargetGroup,
			Status:      models.JobStatusPending,
			Spec:        jobDef.Spec,
			// The job's environment (F-17) and its automation / approval
			// settings are denormalized from the definition onto the instance
			// so the scheduler can apply the environment's policy (approval
			// gate, manual hold) when it drives the instance.
			Environment: jobDef.Environment,
			Automation:  jobDef.Automation,
			Approval:    jobDef.Approval,
			// A new instance starts on its first attempt (F-04); the retry
			// budget and ignore-failed flag are denormalized from the
			// definition's spec, mirroring CreateJob.
			Attempt:   1,
			RunParams: runParams,
			// The pipeline's named secrets (F-12) are denormalized (as
			// ciphertext) onto the instance so the API can decrypt them and
			// hand the plaintext to the execution target.
			Secrets: def.secrets,
			// The job's effective variables (F-21.1.3) are denormalized onto
			// the instance so the API can resolve each to a concrete value at
			// dispatch and hand the plaintext to the execution target.
			Variables: jobDef.Variables,
			// The job's every-key vault imports (F-21.4) are denormalized onto
			// the instance (a snapshot, like the variables) so the API can
			// expand each into one variable per vault key at dispatch.
			VaultImports: jobDef.VaultImports,
			// The run's resolved package snapshot (F-21.6) is denormalized
			// onto the instance so the API can hand it to the execution
			// target (the download_artifact step handler resolves a reference
			// to the version the run picked).
			Artifacts: artifactSnap,
		}
		if jobDef.Spec.Retry != nil {
			job.MaxAttempts = jobDef.Spec.Retry.MaxAttempts
		}
		job.IgnoreFailed = jobDef.Spec.IgnoreFailed
		// The instance's branch flag (F-22) is denormalized from its
		// definition's spec so the scheduler's dependency resolver can read it
		// from the job alone (whether a failed dependency releases the job for
		// its conditions to route on, or skips it).
		job.Branch = jobDef.Spec.Branch
		// The instance's concurrency keys (F-16) are the union of the
		// pipeline's keys and the job's own keys (from its spec), each rendered
		// against the run's parameters and identity (above / below), and
		// denormalized onto the instance so the scheduler's admission gate can
		// hold them while the job is admitted.
		jobKeys, err := renderConcurrencyKeys(jobDef.Spec.ConcurrencyKeys, keyData)
		if err != nil {
			return nil, nil, err
		}
		job.ConcurrencyKeys = jobConcurrencyKeys(pipelineKeys, jobKeys)
		// The instance's step-barrier flag is denormalized from its
		// definition's spec, mirroring CreateJob.
		job.StepBarrier = jobDef.Spec.StepBarrier
		// The instance's failure mode is denormalized from its definition's
		// spec; when the spec sets none it inherits the definition's default
		// (defaulting to FailureModeAll), mirroring CreateJob.
		job.FailureMode = jobDef.Spec.FailureMode
		if job.FailureMode == "" {
			job.FailureMode = def.failureMode
		}
		if job.FailureMode == "" {
			job.FailureMode = models.FailureModeAll
		}
		// The instance's trigger origin and upstream claims are denormalized
		// from the run (F-09): the API stamps them (the trigger name/type and
		// the upstream OIDC claims, prefixed with upstream_) onto the job
		// token it hands to the execution target.
		job.TriggerName = run.TriggerName
		job.TriggerType = run.Trigger
		job.UpstreamClaims = run.UpstreamClaims
		// The instance's combined labels (F-29) are the union of the labels of the
		// pipeline, the job, the environment it targets (if any), and the agent
		// group it targets (if any), with the more specific source winning on a
		// key collision. They are stored as a snapshot: relabeling a resource
		// later does not change the labels recorded on this run. The assigned
		// agent's labels are merged in at dispatch (StartJobExecution) onto the
		// job's execution.
		job.Labels = s.runBaseLabels(tx, def.pipelineLabels, jobDef.Labels, jobDef.Environment, jobDef.TargetGroup)
		if err := tx.Create(job).Error; err != nil {
			return nil, nil, err
		}
		// The instance's combined labels (F-29) are written to the Label table
		// (owner_type "job"); the in-memory field is not a column.
		if err := replaceLabels(tx, models.LabelOwnerJob, job.ID, job.Labels); err != nil {
			return nil, nil, err
		}
		if jobDef.ID != 0 {
			defToInstance[jobDef.ID] = job.ID
		}
		if job.Key != "" {
			keyToInstanceID[job.Key] = job.ID
		}
		instances = append(instances, *job)
	}
	// Pass 2: remap each instance's dependencies to the run's own instance
	// ids. For the current version a definition's depends_on (already resolved
	// from its needs at save time, F-08) are remapped from the definition ids
	// to the run's instance ids. For a version snapshot the needs (keys) are
	// resolved to the run's instance ids via the snapshot's key->id map. A
	// dependency that cannot be resolved is left as-is (best-effort); in
	// practice a pipeline's job dependencies reference other jobs in the same
	// pipeline.
	for i := range instances {
		remapped := remapRunDependencies(def, i, defToInstance, keyToInstanceID)
		if len(remapped) == 0 {
			continue
		}
		if err := tx.Model(&models.Job{}).
			Where("id = ?", instances[i].ID).
			Select("DependsOn").
			Updates(&models.Job{DependsOn: remapped}).Error; err != nil {
			return nil, nil, err
		}
		instances[i].DependsOn = remapped
	}
	return run, instances, nil
}

// runDefinitionFor selects the definition a run's job instances are created
// from (F-11). A run against the current version (PipelineVersion 0) uses the
// pipeline's current job definitions (run_id IS NULL) and the pipeline's
// failure mode. A run against a specific version uses that version's snapshot:
// its job definitions (converted to the Job model, with needs carried in
// needsByIndex so they can be remapped to the run's instance ids) and the
// snapshot's failure mode. A version that does not exist is an error (a run
// can only be created against a version that was recorded).
func (s *Server) runDefinitionFor(tx *gorm.DB, pipeline *models.Pipeline, requestedVersion int) (*runDefinition, error) {
	if requestedVersion <= 0 {
		// A run against the current version: use the pipeline's current job
		// definitions (their own table, F-31 §1 — the run's instances are
		// cloned from them; prior runs' instances are a different species and
		// are never confused with definitions).
		var defs []models.JobDefinition
		if err := tx.Where("pipeline_id = ?", pipeline.ID).Order("id").Find(&defs).Error; err != nil {
			return nil, err
		}
		// Hydrate the definitions' labels (F-29) from the Label table: the
		// in-memory Labels field is not a column, so it is empty after the
		// load. A run's instances combine each job's own labels with the
		// labels of the run's other resources.
		if len(defs) > 0 {
			ids := make([]uint, len(defs))
			for i := range defs {
				ids[i] = defs[i].ID
			}
			byOwner := loadLabelsByOwner(tx, models.LabelOwnerJobDefinition, ids)
			for i := range defs {
				defs[i].Labels = byOwner[defs[i].ID]
			}
		}
		// Express the definitions in the cloner's traditional Job-shaped form
		// (createRunAndInstances reads Key/Name/TargetGroup/Spec/Environment/
		// Automation/Approval/Variables/VaultImports/Labels/DependsOn/ID off
		// these): the split is a STORAGE matter, not a clone-semantics matter.
		jobs := make([]models.Job, 0, len(defs))
		for i := range defs {
			jobs = append(jobs, pseudoJobFromDefinition(defs[i]))
		}
		return &runDefinition{jobs: jobs, failureMode: pipeline.FailureMode, params: pipeline.Params, secrets: pipeline.Secrets, concurrencyKeys: pipeline.ConcurrencyKeys, pipelineLabels: pipeline.Labels, variableSets: pipeline.VariableSets, secretSources: pipeline.SecretSources, artifacts: pipeline.Artifacts}, nil
	}
	// A run against a specific version: use that version's snapshot.
	var version models.PipelineVersion
	if err := tx.Where("pipeline_id = ? AND version = ?", pipeline.ID, requestedVersion).
		First(&version).Error; err != nil {
		if errors.Is(err, gorm.ErrRecordNotFound) {
			return nil, status.Errorf(codes.InvalidArgument, "pipeline %d has no version %d", pipeline.ID, requestedVersion)
		}
		return nil, err
	}
	// Hydrate the version's pipeline-level labels (F-29) from the Label table: a
	// run bound to this version combines the labels that were active when it
	// started.
	version.Labels = loadLabels(tx, models.LabelOwnerPipelineVersion, version.ID)
	jobs := make([]models.Job, 0, len(version.Jobs))
	needsByIndex := make([][]string, len(version.Jobs))
	for i := range version.Jobs {
		snapshot := &version.Jobs[i]
		jobs = append(jobs, models.Job{
			Key:         snapshot.Key,
			Name:        snapshot.Name,
			TargetGroup: snapshot.TargetGroup,
			Spec:        snapshot.Spec,
			// EVERY authoring field participates in the conversion — losing any
			// of them here silently strands the instantiated job (e.g. a
			// dropped Environment queues the job for an ephemeral worker that
			// may not exist, F-11 × F-17). Mirrors pseudoJobFromDefinition.
			Environment:  snapshot.Environment,
			Automation:   snapshot.Automation,
			Approval:     snapshot.Approval,
			Variables:    snapshot.Variables,
			VaultImports: snapshot.VaultImports,
			// The job's labels (F-29) are captured from the snapshot so a run
			// bound to this version combines the labels that were active when it
			// started.
			Labels: snapshot.Labels,
		})
		needsByIndex[i] = snapshot.Needs
	}
	return &runDefinition{jobs: jobs, failureMode: version.FailureMode, params: version.Params, secrets: version.Secrets, concurrencyKeys: version.ConcurrencyKeys, pipelineLabels: version.Labels, variableSets: version.VariableSets, secretSources: version.SecretSources, artifacts: version.Artifacts, needsByIndex: needsByIndex}, nil
}

// pseudoJobFromDefinition expresses a stored definition (F-31 §1) in the
// Job-shaped form the run-clone path has traditionally spoken. Only the
// definition's authoring fields participate; the instance-specific fields
// (status, attempt, outputs, ...) are left zero-valued — the cloner fills
// them. CRITICAL: the definition's ID rides along — the cloner's
// defToInstance map (definition id → instance id) is keyed on it for the
// current-version dependency remap; a zero ID would strand the remap on the
// raw definition ids (which cease to exist in the jobs table after the
// split).
func pseudoJobFromDefinition(d models.JobDefinition) models.Job {
	return models.Job{
		ID:           d.ID,
		Key:          d.Key,
		Name:         d.Name,
		TargetGroup:  d.TargetGroup,
		Spec:         d.Spec,
		Environment:  d.Environment,
		Automation:   d.Automation,
		Approval:     d.Approval,
		Variables:    d.Variables,
		VaultImports: d.VaultImports,
		Labels:       d.Labels,
		DependsOn:    d.DependsOn,
	}
}

// jobConcurrencyKeys returns a job's effective concurrency keys (F-16): the
// union of the pipeline's concurrency keys and the job's own keys (from its
// spec), de-duplicated and in a stable order (the pipeline's keys first, then
// the job's own keys not already in the pipeline's set). The result is
// denormalized onto the job instance so the scheduler's admission gate can
// hold the keys while the job is admitted.
func jobConcurrencyKeys(pipelineKeys, jobKeys []string) []string {
	seen := make(map[string]struct{}, len(pipelineKeys)+len(jobKeys))
	out := make([]string, 0, len(pipelineKeys)+len(jobKeys))
	for _, key := range pipelineKeys {
		if key == "" {
			continue
		}
		if _, ok := seen[key]; ok {
			continue
		}
		seen[key] = struct{}{}
		out = append(out, key)
	}
	for _, key := range jobKeys {
		if key == "" {
			continue
		}
		if _, ok := seen[key]; ok {
			continue
		}
		seen[key] = struct{}{}
		out = append(out, key)
	}
	return out
}

// remapRunDependencies computes a run instance's depends_on (the ids of the
// run's own job instances it depends on) from the run's definition (F-11). For
// the current version the instance's DependsOn (already resolved from its
// needs at save time, F-08) are remapped from the definition ids to the run's
// instance ids. For a version snapshot the needs (keys) are resolved to the
// run's instance ids via the snapshot's key->id map. A dependency that cannot
// be resolved is dropped (best-effort); in practice a pipeline's job
// dependencies reference other jobs in the same pipeline.
func remapRunDependencies(def *runDefinition, index int, defToInstance map[uint]uint, keyToInstanceID map[string]uint) []uint {
	if def.needsByIndex != nil {
		// A version snapshot: resolve the needs (keys) to the run's instance
		// ids via the key->instance-id map built in pass 1.
		return resolveNeedsToDependsOn(def.needsByIndex[index], keyToInstanceID)
	}
	// The current version: remap the definition's depends_on (definition ids,
	// already resolved from its needs at save time, F-08) to the run's
	// instance ids.
	remapped := make([]uint, 0, len(def.jobs[index].DependsOn))
	for _, defDepID := range def.jobs[index].DependsOn {
		if instID, ok := defToInstance[defDepID]; ok {
			remapped = append(remapped, instID)
		} else {
			remapped = append(remapped, defDepID)
		}
	}
	return remapped
}

// TriggerRun atomically claims a trigger-fired run (F-09): it creates a
// PipelineRun (started by the named trigger of the pipeline) and one job
// instance per job definition, exactly like CreateRun, but only if the
// trigger has not already started a run for the same fire window. The dedup
// is what keeps a trigger from firing twice for the same window when the
// scheduler is restarted or two replicas race:
//
//   - a cron trigger passes its cron period as the dedup window: a run
//     started by the same trigger within that window suppresses a duplicate;
//   - an event trigger records the source run's id: the same source run can
//     never start the same downstream run twice.
//
// The check and the create run in a single transaction that locks the
// pipeline row, so two concurrent claims are serialized: the first creates the
// run, the second sees it and is a no-op. It returns the run that claimed the
// window (created by this call, or by an earlier call) and whether this call
// created it.
func (s *Server) TriggerRun(ctx context.Context, req *dbpb.TriggerRunRequest) (*dbpb.TriggerRunResponse, error) {
	if req.GetPipelineId() == 0 {
		return nil, status.Error(codes.InvalidArgument, "pipeline_id is required")
	}
	if req.GetTriggerName() == "" {
		return nil, status.Error(codes.InvalidArgument, "trigger_name is required")
	}
	pipelineID := uint(req.GetPipelineId())
	response := &dbpb.TriggerRunResponse{}
	err := s.db.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		// Lock the pipeline row so concurrent claims of the same trigger are
		// serialized: the first creates the run, the rest see it and no-op.
		var pipeline models.Pipeline
		if err := tx.Clauses(clause.Locking{Strength: "UPDATE"}).First(&pipeline, pipelineID).Error; err != nil {
			return err
		}
		// A disabled pipeline starts no new runs — including trigger-fired
		// ones. Checked inside the locked transaction so a disable racing
		// a fire cannot slip a run through.
		if pipeline.Disabled {
			return errPipelineDisabled(pipelineID)
		}
		// Hydrate the pipeline's labels (F-29) from the Label table: a trigger-fired
		// run (always the current version) combines them onto the run's job
		// instances.
		pipeline.Labels = loadLabels(tx, models.LabelOwnerPipeline, pipelineID)
		// Deduplicate against a run the same trigger already started for this
		// fire window.
		if existing, created, err := s.findDuplicateTriggerRun(tx, pipelineID, req); err != nil {
			return err
		} else if created {
			// An earlier claim already started this run; this call is a no-op.
			response.Run = toProtoRun(existing)
			response.Created = false
			return nil
		}
		// No duplicate: create the run and its job instances. A trigger-fired
		// run always executes the pipeline's current version (F-11), which is
		// recorded on the run.
		sourceRunID := sourceRunIDFromParams(req.GetParams())
		run := &models.PipelineRun{
			PipelineID:      pipelineID,
			PipelineVersion: pipeline.Version,
			Status:          models.RunStatusPending,
			Trigger:         triggerSourceFromType(req.GetTriggerType()),
			TriggerName:     req.GetTriggerName(),
			SourceRunID:     sourceRunID,
			Params:          req.GetParams(),
			UpstreamClaims:  upstreamClaimsFromStruct(req.GetUpstreamClaims()),
		}
		createdRun, instances, err := s.createRunAndInstances(ctx, tx, &pipeline, run, 0)
		if err != nil {
			return err
		}
		response.Run = toProtoRun(createdRun)
		response.Created = true
		for i := range instances {
			response.Jobs = append(response.Jobs, toProtoJob(&instances[i]))
		}
		return nil
	})
	if err != nil {
		return nil, grpcErr(err)
	}
	return response, nil
}

// findDuplicateTriggerRun reports whether a run the same trigger already
// started for this fire window exists (F-09). It returns the existing run and
// true when a duplicate is found (the caller should no-op), or nil and false
// when the trigger may create a run. A cron trigger (a dedup window is set)
// matches a run started by the same trigger within the window; an event
// trigger (no window) matches a run started by the same source run.
func (s *Server) findDuplicateTriggerRun(tx *gorm.DB, pipelineID uint, req *dbpb.TriggerRunRequest) (*models.PipelineRun, bool, error) {
	query := tx.Model(&models.PipelineRun{}).
		Where("pipeline_id = ? AND trigger_name = ?", pipelineID, req.GetTriggerName())
	if window := req.GetDedupWindow().AsDuration(); window > 0 {
		// A cron trigger: a run started by the same trigger within the window
		// (its cron period) suppresses a duplicate.
		since := time.Now().UTC().Add(-window)
		query = query.Where("created_at >= ?", since)
	} else if sourceRunID := sourceRunIDFromParams(req.GetParams()); sourceRunID != nil {
		// An event trigger: the same source run can never start the same
		// downstream run twice.
		query = query.Where("source_run_id = ?", *sourceRunID)
	}
	var existing []models.PipelineRun
	if err := query.Order("id DESC").Limit(1).Find(&existing).Error; err != nil {
		return nil, false, err
	}
	if len(existing) == 0 {
		return nil, false, nil
	}
	return &existing[0], true, nil
}

// sourceRunIDFromParams extracts the source run's id (an event trigger, F-09)
// from a run's params, or nil when absent.
func sourceRunIDFromParams(params map[string]string) *uint {
	raw, ok := params[models.ParamKeySourceRun]
	if !ok || raw == "" {
		return nil
	}
	id, err := strconv.ParseUint(raw, 10, 64)
	if err != nil {
		return nil
	}
	value := uint(id)
	return &value
}

// triggerSourceFromType maps a trigger's kind to the run's trigger source
// (F-09): the value recorded on the run's Trigger field.
func triggerSourceFromType(t dbpb.TriggerType) string {
	switch t {
	case dbpb.TriggerType_TRIGGER_TYPE_CRON:
		return models.TriggerSourceCron
	case dbpb.TriggerType_TRIGGER_TYPE_WEBHOOK:
		return models.TriggerSourceWebhook
	case dbpb.TriggerType_TRIGGER_TYPE_EVENT:
		return models.TriggerSourceEvent
	default:
		return models.TriggerSourceManual
	}
}

// GetRun fetches a pipeline run from the Database service.
func (s *Server) GetRun(ctx context.Context, req *dbpb.GetRunRequest) (*dbpb.PipelineRun, error) {
	if req.GetId() == 0 {
		return nil, status.Error(codes.InvalidArgument, "run id is required")
	}
	var run models.PipelineRun
	if err := s.db.WithContext(ctx).Preload("Pipeline").First(&run, req.GetId()).Error; err != nil {
		return nil, grpcErr(err)
	}
	return toProtoRun(&run), nil
}

// ListRuns lists pipeline runs, optionally filtered by pipeline and status.
func (s *Server) ListRuns(ctx context.Context, req *dbpb.ListRunsRequest) (*dbpb.ListRunsResponse, error) {
	query := s.db.WithContext(ctx).Model(&models.PipelineRun{})
	if req.GetPipelineId() > 0 {
		query = query.Where("pipeline_id = ?", req.GetPipelineId())
	}
	if runStatus := req.GetStatus(); runStatus != dbpb.RunStatus_RUN_STATUS_UNSPECIFIED {
		modelStatus, err := runStatusFromProto(runStatus)
		if err != nil {
			return nil, status.Error(codes.InvalidArgument, err.Error())
		}
		query = query.Where("status = ?", modelStatus)
	}
	// When a label filter is requested (F-29), keep only the runs that have at
	// least one job instance carrying every one of the given key/value labels. A
	// run's labels are the combined labels stored on its job instances, so the
	// match is against the job instances' label rows (the normalized Label table).
	if len(req.GetLabels()) > 0 {
		runIDs, err := s.runIDsMatchingLabels(ctx, req.GetLabels())
		if err != nil {
			return nil, grpcErr(err)
		}
		if len(runIDs) == 0 {
			// No run's job instances carry the labels; return an empty result.
			return &dbpb.ListRunsResponse{}, nil
		}
		query = query.Where("id IN ?", runIDs)
	}
	if finishedAfter := req.GetFinishedAfter(); finishedAfter != nil {
		// A run that has not finished (finished_at is null) is excluded.
		// .UTC(): storage-zone bound (timestamp standard; see
		// ListAuditEvents' annotation for the driver quirk).
		query = query.Where("finished_at IS NOT NULL AND finished_at >= ?", finishedAfter.AsTime().UTC())
	}
	// Preload each run's pipeline so the response carries the pipeline's name
	// (F-09): the scheduler's event loop matches a finished run against the
	// pipelines its event triggers watch by name, without fetching every
	// pipeline. Ordered MOST RECENT FIRST (descending id), honoring the
	// documented contract (the API's GET /api/pipelines/{id}/runs and the UI's
	// runs tab both assume it); consumers that iterate in order see the newest
	// run first.
	var runs []models.PipelineRun
	if err := query.Preload("Pipeline").Order("id DESC").Find(&runs).Error; err != nil {
		return nil, grpcErr(err)
	}
	response := &dbpb.ListRunsResponse{}
	for i := range runs {
		response.Runs = append(response.Runs, toProtoRun(&runs[i]))
	}
	return response, nil
}

// UpdateRun applies a partial update to a run: a status of
// RUN_STATUS_UNSPECIFIED leaves the status unchanged, and nil timestamps leave
// the corresponding field unchanged. The scheduler's run-status loop uses it
// to persist a run's derived status and start/finish timestamps.
func (s *Server) UpdateRun(ctx context.Context, req *dbpb.UpdateRunRequest) (*dbpb.PipelineRun, error) {
	if req.GetId() == 0 {
		return nil, status.Error(codes.InvalidArgument, "run id is required")
	}
	var run models.PipelineRun
	if err := s.db.WithContext(ctx).First(&run, req.GetId()).Error; err != nil {
		return nil, grpcErr(err)
	}
	updates := map[string]any{}
	if runStatus := req.GetStatus(); runStatus != dbpb.RunStatus_RUN_STATUS_UNSPECIFIED {
		modelStatus, err := runStatusFromProto(runStatus)
		if err != nil {
			return nil, status.Error(codes.InvalidArgument, err.Error())
		}
		updates["status"] = modelStatus
	}
	if timestamp := req.GetStartedAt(); timestamp != nil {
		instant := timestamp.AsTime()
		updates["started_at"] = &instant
	}
	if timestamp := req.GetFinishedAt(); timestamp != nil {
		instant := timestamp.AsTime()
		updates["finished_at"] = &instant
	}
	if len(updates) > 0 {
		updates["updated_at"] = time.Now().UTC()
		if err := s.db.WithContext(ctx).Model(&models.PipelineRun{}).
			Where("id = ?", req.GetId()).
			Updates(updates).Error; err != nil {
			return nil, grpcErr(err)
		}
	}
	// RETARGET (repair knobs): move the run's job instances to real
	// environments. A run created against a version snapshot that predates a
	// job gaining its environment instantiates jobs with NO routing target (no
	// environment, no target group): the dispatcher queues them for an ephemeral
	// worker and no target claims them — they strand pending forever.
	// Re-pointing the instances at real environments puts them on the agents'
	// pull path (ListPendingByGroup matches environment OR group). ALSO a
	// BOOKKEEPING correction for TERMINAL runs: a run-wide retarget collapses
	// every instance onto one environment, and the runs list derives each
	// run's Environments column from the instances' environment — so
	// restoring the intended per-job topology (retarget_by_key) fixes the
	// display for runs that already FINISHED. Applies to instances in ANY
	// status (routing only matters while pending; for terminal runs it is a
	// truthful-record repair); every environment named must EXIST (typo
	// protection). Two granularities: retarget_environment moves ALL instances
	// to one environment (run-wide); retarget_by_key addresses them INDIVIDUALLY
	// by job key (restores a flattened run to its intended per-job topology).
	// Individual WINS when both are set.
	if byKey := req.GetRetargetByKey(); len(byKey) > 0 {
		names := make([]string, 0, len(byKey))
		for _, env := range byKey {
			names = append(names, env)
		}
		if err := s.requireEnvironmentsExist(ctx, names); err != nil {
			return nil, err
		}
		for key, env := range byKey {
			if err := s.db.WithContext(ctx).Model(&models.Job{}).
				Where("run_id = ? AND key = ?", req.GetId(), key).
				Update("environment", env).Error; err != nil {
				return nil, grpcErr(err)
			}
		}
	} else if env := req.GetRetargetEnvironment(); env != "" {
		if err := s.requireEnvironmentsExist(ctx, []string{env}); err != nil {
			return nil, err
		}
		if err := s.db.WithContext(ctx).Model(&models.Job{}).
			Where("run_id = ?", req.GetId()).
			Update("environment", env).Error; err != nil {
			return nil, grpcErr(err)
		}
	}
	// RELEASE-NAME OVERWRITE (bookkeeping twin of the retarget knobs): a run
	// created before the inheritance feature — or any run whose label needs
	// correcting — can be RENAMED after the fact. An empty string is treated
	// as unset (clearing a name is not supported).
	if name := req.GetReleaseName(); name != "" {
		if err := s.db.WithContext(ctx).Model(&models.PipelineRun{}).
			Where("id = ?", req.GetId()).
			Update("release_name", name).Error; err != nil {
			return nil, grpcErr(err)
		}
	}
	if err := s.db.WithContext(ctx).First(&run, req.GetId()).Error; err != nil {
		return nil, grpcErr(err)
	}
	return toProtoRun(&run), nil
}

// requireEnvironmentsExist validates that every named environment EXISTS
// (typo protection for the retarget knobs): the first missing name aborts with
// InvalidArgument naming it.
func (s *Server) requireEnvironmentsExist(ctx context.Context, names []string) error {
	for _, name := range names {
		var count int64
		if err := s.db.WithContext(ctx).Model(&models.Environment{}).
			Where("name = ?", name).Count(&count).Error; err != nil {
			return grpcErr(err)
		}
		if count == 0 {
			return status.Errorf(codes.InvalidArgument, "unknown environment %q", name)
		}
	}
	return nil
}

// ---------------------------------------------------------------------------
// Pipeline versions (F-11)
// ---------------------------------------------------------------------------

// ListPipelineVersions returns a pipeline's version history (F-11), most recent
// first. Each version is an immutable snapshot of the pipeline's definition at
// that version, so a run bound to a version can be inspected (or re-executed)
// against the exact definition it ran.
func (s *Server) ListPipelineVersions(ctx context.Context, req *dbpb.ListPipelineVersionsRequest) (*dbpb.ListPipelineVersionsResponse, error) {
	if req.GetPipelineId() == 0 {
		return nil, status.Error(codes.InvalidArgument, "pipeline_id is required")
	}
	var versions []models.PipelineVersion
	if err := s.db.WithContext(ctx).
		Where("pipeline_id = ?", req.GetPipelineId()).
		Order("version DESC").
		Find(&versions).Error; err != nil {
		return nil, grpcErr(err)
	}
	// Hydrate each version's pipeline-level labels (F-29) from the Label table.
	s.hydrateVersionLabels(ctx, versions)
	response := &dbpb.ListPipelineVersionsResponse{}
	for i := range versions {
		response.Versions = append(response.Versions, toProtoPipelineVersion(&versions[i]))
	}
	return response, nil
}

// GetPipelineVersion returns the immutable snapshot of one version of a
// pipeline's definition (F-11). A version that does not exist is NotFound.
func (s *Server) GetPipelineVersion(ctx context.Context, req *dbpb.GetPipelineVersionRequest) (*dbpb.PipelineVersion, error) {
	if req.GetPipelineId() == 0 {
		return nil, status.Error(codes.InvalidArgument, "pipeline_id is required")
	}
	if req.GetVersion() <= 0 {
		return nil, status.Error(codes.InvalidArgument, "version is required")
	}
	var version models.PipelineVersion
	if err := s.db.WithContext(ctx).
		Where("pipeline_id = ? AND version = ?", req.GetPipelineId(), req.GetVersion()).
		First(&version).Error; err != nil {
		return nil, grpcErr(err)
	}
	// Hydrate the version's pipeline-level labels (F-29) from the Label table.
	version.Labels = loadLabels(s.db.WithContext(ctx), models.LabelOwnerPipelineVersion, version.ID)
	return toProtoPipelineVersion(&version), nil
}

// ---------------------------------------------------------------------------
// Jobs
// ---------------------------------------------------------------------------

func (s *Server) CreateJob(ctx context.Context, req *dbpb.CreateJobRequest) (*dbpb.Job, error) {
	if req.GetName() == "" {
		return nil, status.Error(codes.InvalidArgument, "job name is required")
	}
	spec := specFromProto(req.GetSpec())
	job := &models.Job{
		Key:         req.GetKey(),
		Name:        req.GetName(),
		TargetGroup: req.GetTargetGroup(),
		Status:      models.JobStatusPending,
		Spec:        spec,
		// A new job starts on its first attempt (F-04). The retry budget is
		// denormalized from the spec's retry policy so the UI can render
		// "attempt N of M" without the spec.
		Attempt:   1,
		DependsOn: dependsOnFromProto(req.GetDependsOn()),
	}
	if spec.Retry != nil {
		job.MaxAttempts = spec.Retry.MaxAttempts
	}
	// The job's concurrency keys (F-16) are the union of its pipeline's keys
	// and its own keys (from its spec). For a job with no pipeline the set is
	// just its own keys. The pipeline's keys are read below (when the job
	// belongs to a pipeline) and the union is computed after that.
	var pipelineKeys []string
	// The job's ignore-failed flag is denormalized from the spec so the
	// scheduler's dependency resolver can treat a failed job with the flag set
	// as satisfied without re-reading the spec (F-06).
	job.IgnoreFailed = spec.IgnoreFailed
	// The job's branch flag (F-22) is denormalized from the spec so the
	// scheduler's dependency resolver can read it from the job alone (whether
	// a failed dependency releases the job for its conditions to route on, or
	// skips it).
	job.Branch = spec.Branch
	// The job's step-barrier flag is denormalized from the spec so the
	// execution target can tell from the job alone whether to synchronize its
	// agents at step boundaries.
	job.StepBarrier = spec.StepBarrier
	// The job's failure mode is denormalized from the spec; when the spec sets
	// none it inherits the pipeline's default (defaulting to FailureModeAll).
	job.FailureMode = spec.FailureMode
	if req.GetPipelineId() > 0 {
		pipelineID := uint(req.GetPipelineId())
		job.PipelineID = &pipelineID
		var pipeline models.Pipeline
		if err := s.db.WithContext(ctx).First(&pipeline, pipelineID).Error; err != nil {
			return nil, grpcErr(err)
		}
		pipelineKeys = pipeline.ConcurrencyKeys
		if job.FailureMode == "" {
			job.FailureMode = pipeline.FailureMode
		}
		// Adding a job DEFINITION to a pipeline changes the pipeline's DAG
		// (F-08): the new definition's key must be unique and its needs must
		// reference existing keys without forming a cycle. Validate the
		// pipeline's existing definitions together with the new one before
		// persisting anything, so a pipeline is never left in an unrunnable
		// state. A job created directly under a run (run_id set) is a run
		// INSTANCE, not a definition, and is not part of the pipeline's DAG,
		// so it is not validated here.
		if req.GetRunId() == 0 {
			var existing []models.JobDefinition
			if err := s.db.WithContext(ctx).
				Where("pipeline_id = ?", pipelineID).
				Order("id").Find(&existing).Error; err != nil {
				return nil, grpcErr(err)
			}
			// Reconstruct each existing definition's needs (keys) from its
			// depends_on (ids) so the DAG can be validated (F-08): the backend
			// stores dependencies as ids, and needs is only the authoring form.
			newDef := &dbpb.JobDefinition{Key: job.Key, Name: job.Name, Needs: req.GetNeeds()}
			if err := validateJobDAG(append(dagProtobufForms(existing), newDef)); err != nil {
				return nil, status.Error(codes.InvalidArgument, err.Error())
			}
			// Persist the definition in its own table (F-31 §1) — the request's
			// job fields DESCRIBE the definition; the stored row carries only the
			// authoring form. The job's raw depends_on (F-06, set from the request)
			// is preserved on the definition row: a definition may carry both
			// raw-id dependencies and key-based needs.
			def := models.JobDefinition{
				PipelineID:  pipelineID,
				Key:         job.Key,
				Name:        job.Name,
				TargetGroup: job.TargetGroup,
				Spec:        job.Spec,
				DependsOn:   job.DependsOn,
			}
			if resolved := resolveNeedsToDependsOn(req.GetNeeds(), keyToIDMap(existing)); len(resolved) > 0 {
				def.DependsOn = append(def.DependsOn, resolved...)
			}
			if err := s.db.WithContext(ctx).Create(&def).Error; err != nil {
				return nil, grpcErr(err)
			}
			// Respond in the job's wire form (the caller treats the created
			// thing as a job): the definition's id is the created row's id.
			job.ID = def.ID
			job.RunID = nil
			return toProtoJob(job), nil
		}
	}
	if job.FailureMode == "" {
		job.FailureMode = models.FailureModeAll
	}
	// The job's concurrency keys (F-16) are the union of its pipeline's keys
	// (empty for a standalone job) and its own keys (from its spec),
	// denormalized onto the job so the scheduler's admission gate can hold
	// them while the job is admitted.
	job.ConcurrencyKeys = jobConcurrencyKeys(pipelineKeys, spec.ConcurrencyKeys)
	if req.GetRunId() > 0 {
		runID := uint(req.GetRunId())
		job.RunID = &runID
		var run models.PipelineRun
		if err := s.db.WithContext(ctx).First(&run, runID).Error; err != nil {
			return nil, grpcErr(err)
		}
	}
	if err := s.db.WithContext(ctx).Create(job).Error; err != nil {
		return nil, grpcErr(err)
	}
	return toProtoJob(job), nil
}

func (s *Server) GetJob(ctx context.Context, req *dbpb.GetJobRequest) (*dbpb.Job, error) {
	var job models.Job
	err := s.db.WithContext(ctx).First(&job, req.GetId()).Error
	if err == nil {
		// Hydrate the job's labels (F-29) from the Label table.
		job.Labels = loadLabels(s.db.WithContext(ctx), models.LabelOwnerJob, job.ID)
		return toProtoJob(&job), nil
	}
	if !errors.Is(err, gorm.ErrRecordNotFound) {
		return nil, grpcErr(err)
	}
	// F-31 §1 ROUND TRIP: the id may name a job DEFINITION (forged via
	// CreateJob with a pipeline, which responds in the job's wire form).
	// Serve it in the same dress — the legacy world's ids round-tripped
	// because the definition WAS a job row; the split must not regress the
	// caller's ability to fetch what it was told it created.
	var def models.JobDefinition
	if derr := s.db.WithContext(ctx).First(&def, req.GetId()).Error; derr != nil {
		return nil, grpcErr(err) // the original NotFound is authoritative
	}
	fm := def.Spec.FailureMode
	if fm == "" {
		var pipeline models.Pipeline
		if perr := s.db.WithContext(ctx).First(&pipeline, def.PipelineID).Error; perr == nil {
			fm = pipeline.FailureMode
		}
	}
	if fm == "" {
		fm = models.FailureModeAll
	}
	maxAttempts := 0
	if def.Spec.Retry != nil {
		maxAttempts = def.Spec.Retry.MaxAttempts
	}
	return toProtoJob(&models.Job{
		Model:        gorm.Model{ID: def.ID},
		PipelineID:   &def.PipelineID,
		Key:          def.Key,
		Name:         def.Name,
		TargetGroup:  def.TargetGroup,
		Status:       models.JobStatusPending,
		Spec:         def.Spec,
		Attempt:      1,
		MaxAttempts:  maxAttempts,
		IgnoreFailed: def.Spec.IgnoreFailed,
		Branch:       def.Spec.Branch,
		StepBarrier:  def.Spec.StepBarrier,
		FailureMode:  fm,
		Environment:  def.Environment,
		Automation:   def.Automation,
		Approval:     def.Approval,
		Variables:    def.Variables,
		VaultImports: def.VaultImports,
		Labels:       loadLabels(s.db.WithContext(ctx), models.LabelOwnerJobDefinition, def.ID),
	}), nil
}

func (s *Server) ListJobs(ctx context.Context, req *dbpb.ListJobsRequest) (*dbpb.ListJobsResponse, error) {
	query := s.db.WithContext(ctx).Model(&models.Job{})
	if req.GetPipelineId() > 0 {
		query = query.Where("pipeline_id = ?", req.GetPipelineId())
	}
	// A restricted request (F-14) keeps only jobs of the caller's visible
	// pipelines; an empty list means no jobs at all.
	if req.GetRestricted() {
		if len(req.PipelineIds) == 0 {
			return &dbpb.ListJobsResponse{}, nil
		}
		query = query.Where("pipeline_id IN ?", req.PipelineIds)
	}
	if req.GetRunId() > 0 {
		query = query.Where("run_id = ?", req.GetRunId())
	}
	if jobStatus := req.GetStatus(); jobStatus != dbpb.JobStatus_JOB_STATUS_UNSPECIFIED {
		modelStatus, err := jobStatusFromProto(jobStatus)
		if err != nil {
			return nil, status.Error(codes.InvalidArgument, err.Error())
		}
		query = query.Where("status = ?", modelStatus)
	}
	var jobs []models.Job
	if err := query.Order("id").Find(&jobs).Error; err != nil {
		return nil, grpcErr(err)
	}
	// Hydrate the jobs' labels (F-29) from the Label table.
	s.hydrateJobLabels(ctx, jobs)
	response := &dbpb.ListJobsResponse{}
	for i := range jobs {
		response.Jobs = append(response.Jobs, toProtoJob(&jobs[i]))
	}
	return response, nil
}

// ListRetriableJobs returns the jobs the scheduler's retry loop should
// re-dispatch (F-04): jobs that are failed and still have retries remaining
// (a retry policy with max_attempts > 0 and an attempt counter below the
// budget, i.e. attempt < max_attempts + 1). The filter is applied in the
// database so the retry loop never pulls every failed job over the wire as
// the system grows. A job that has exhausted its retries (attempt >=
// max_attempts + 1) or has no retry policy (max_attempts = 0) is not returned.
func (s *Server) ListRetriableJobs(ctx context.Context, req *dbpb.ListRetriableJobsRequest) (*dbpb.ListJobsResponse, error) {
	var jobs []models.Job
	err := s.db.WithContext(ctx).
		Model(&models.Job{}).
		Where("status = ? AND max_attempts > 0 AND attempt < max_attempts + 1", models.JobStatusFailed).
		Order("id").
		Find(&jobs).Error
	if err != nil {
		return nil, grpcErr(err)
	}
	// Hydrate the jobs' labels (F-29) from the Label table.
	s.hydrateJobLabels(ctx, jobs)
	response := &dbpb.ListJobsResponse{}
	for i := range jobs {
		response.Jobs = append(response.Jobs, toProtoJob(&jobs[i]))
	}
	return response, nil
}

// UpdateJob applies a partial update: a status of JOB_STATUS_UNSPECIFIED
// leaves the status unchanged, and nil timestamps leave the corresponding
// field unchanged.
func (s *Server) UpdateJob(ctx context.Context, req *dbpb.UpdateJobRequest) (*dbpb.Job, error) {
	if req.GetId() == 0 {
		return nil, status.Error(codes.InvalidArgument, "job id is required")
	}
	// The job must exist.
	var job models.Job
	if err := s.db.WithContext(ctx).First(&job, req.GetId()).Error; err != nil {
		return nil, grpcErr(err)
	}
	// Build the set of fields to update.
	updates := map[string]any{}
	if jobStatus := req.GetStatus(); jobStatus != dbpb.JobStatus_JOB_STATUS_UNSPECIFIED {
		modelStatus, err := jobStatusFromProto(jobStatus)
		if err != nil {
			return nil, status.Error(codes.InvalidArgument, err.Error())
		}
		updates["status"] = modelStatus
		// When a target reports the job awaiting_approval (F-13), stamp when it
		// entered the gate so the UI can show how long it has been waiting.
		if modelStatus == models.JobStatusAwaitingApproval {
			now := time.Now().UTC()
			updates["approval_requested_at"] = &now
		}
	}
	if timestamp := req.GetStartedAt(); timestamp != nil {
		instant := timestamp.AsTime()
		updates["started_at"] = &instant
	}
	if timestamp := req.GetFinishedAt(); timestamp != nil {
		instant := timestamp.AsTime()
		updates["finished_at"] = &instant
	}
	// approval_message (F-13) is the (rendered) message an approval gate shows
	// to the user; it is set by the execution target when it reports the job
	// awaiting_approval. A non-empty message is persisted; an empty one leaves
	// the previously recorded message unchanged.
	if message := req.GetApprovalMessage(); message != "" {
		updates["approval_message"] = message
	}
	// F-27 gate fields (approvers / quorum / step): OVERWRITTEN when the target
	// reports the job awaiting_approval (entering a gate) and CLEARED when the
	// job leaves the gate (reports any other status while currently awaiting),
	// so a resolved or retried job does not advertise a stale gate. They are
	// written via a Select patch (not the map above) because ApprovalApprovers
	// is a JSON-serializer column — GORM only runs a field's serializer when the
	// value flows through the model's reflected field. Guarded to non-terminal
	// jobs so a late report cannot scribble on a finished job.
	enteredGate := req.GetStatus() == dbpb.JobStatus_JOB_STATUS_AWAITING_APPROVAL
	// Entering the gate OVERWRITES the F-27 fields; leaving it (reporting any
	// OTHER status while currently awaiting) CLEARS them, so a resolved or
	// abandoned job does not advertise a stale gate. The resolution itself
	// (ResolveApproval, incl. the quorum flip) exits via its OWN conditional
	// UPDATE — not through here — so the fields survive the flip and the vote
	// ledger stays attributable.
	if !isTerminalJobStatus(job.Status) && (enteredGate || job.Status == models.JobStatusAwaitingApproval) {
		gateSel := []string{"ApprovalApprovers", "ApprovalQuorum", "ApprovalStep"}
		gatePatch := &models.Job{}
		if enteredGate {
			gatePatch.ApprovalApprovers = nonNilStrings(req.GetApprovalApprovers())
			gatePatch.ApprovalQuorum = int(req.GetApprovalQuorum())
			gatePatch.ApprovalStep = req.GetApprovalStep()
		} else {
			gatePatch.ApprovalApprovers = nil
			gatePatch.ApprovalQuorum = 0
			gatePatch.ApprovalStep = ""
		}
		if err := s.db.WithContext(ctx).
			Model(&models.Job{}).
			Where("id = ?", req.GetId()).
			Select(gateSel).
			Updates(gatePatch).Error; err != nil {
			return nil, grpcErr(err)
		}
	}
	// step_results (F-06) are informational per-step outcomes, not part of
	// the terminal-status guard below: they are persisted whenever the
	// execution target reports them, even on the job's final report.
	//
	// This uses Updates with an explicit Select (not the map-based Update)
	// because GORM only runs a field's serializer (here, JSON) when the
	// update value flows through the model's reflected field — a raw
	// map-based Update hands the driver the unserialized Go value directly,
	// which SQLite's driver cannot bind.
	if results := req.GetStepResults(); len(results) > 0 {
		if err := s.db.WithContext(ctx).
			Model(&models.Job{}).
			Where("id = ?", req.GetId()).
			Select("StepResults").
			Updates(&models.Job{StepResults: stepResultsFromProto(results)}).Error; err != nil {
			return nil, grpcErr(err)
		}
	}
	// outputs (F-06) are the named values the job produced, reported by the
	// execution target alongside its final status. Like step_results above,
	// they are persisted whenever the target reports them (even on the job's
	// final report) and are not part of the terminal-status guard below.
	if outputs := req.GetOutputs(); len(outputs) > 0 {
		if err := s.db.WithContext(ctx).
			Model(&models.Job{}).
			Where("id = ?", req.GetId()).
			Select("Outputs").
			Updates(&models.Job{Outputs: outputs}).Error; err != nil {
			return nil, grpcErr(err)
		}
	}
	// clear_depends_on (F-06) is set by the scheduler's dependency resolver
	// once a job's dependencies are satisfied and it has been dispatched, so
	// the resolver does not reconsider it on its next tick. It is independent
	// of the terminal-status guard below (clearing it does not change
	// status). Like step_results above, this uses Updates with an explicit
	// Select rather than the map-based Update: the value is nil either way,
	// but a map-based Update would not run the field's serializer for a
	// non-nil DependsOn if this were ever reused for that.
	//
	// dependency_observations (F-22) travel with clear_depends_on: the
	// resolver captures the dependencies' terminal outcomes at the SAME
	// moment it clears depends_on (because the clearance destroys the only
	// record of which jobs were depended upon). Both fields are written in
	// ONE selective update (a single variadic Select — chaining Select calls
	// REPLACES the field list, so the last one would win and the other write
	// would be silently dropped).
	if req.GetClearDependsOn() || len(req.GetDependencyObservations()) > 0 {
		fields := []string{}
		patch := &models.Job{}
		if req.GetClearDependsOn() {
			patch.DependsOn = nil
			fields = append(fields, "DependsOn")
		}
		if obs := req.GetDependencyObservations(); len(obs) > 0 {
			converted, err := dependencyObservationsFromProto(obs)
			if err != nil {
				return nil, status.Error(codes.InvalidArgument, err.Error())
			}
			patch.DependencyObservations = converted
			fields = append(fields, "DependencyObservations")
		}
		if err := s.db.WithContext(ctx).
			Model(&models.Job{}).
			Where("id = ?", req.GetId()).
			Select(fields).
			Updates(patch).Error; err != nil {
			return nil, grpcErr(err)
		}
	}
	if len(updates) > 0 {
		updates["updated_at"] = time.Now().UTC()
		// A status report from a target must not clobber a job that has
		// already reached a terminal state (F-05): once a job is succeeded,
		// failed, cancelled, or timed_out, a late report (e.g. a target that
		// finished just as it was cancelled) is ignored. The conditional
		// update is atomic, so a concurrent cancellation (Database.CancelJob)
		// or reap (Database.ReapJob) wins over a late target report. A job
		// that is awaiting approval (F-13) is not terminal: a target that
		// paused at an approval gate reports its final status (succeeded after
		// approval, failed after rejection) once the gate is resolved, so
		// awaiting_approval is an updatable state like pending and running.
		// PARKED (F-13.1) is likewise updatable: the resume worker reports the
		// continuation's outcome against the same job row.
		result := s.db.WithContext(ctx).
			Model(&models.Job{}).
			Where("id = ? AND status IN ?", req.GetId(), []models.JobStatus{models.JobStatusPending, models.JobStatusRunning, models.JobStatusAwaitingApproval, models.JobStatusAwaitingProceed, models.JobStatusParked}).
			Updates(updates)
		if result.Error != nil {
			return nil, grpcErr(result.Error)
		}
		if result.RowsAffected == 0 {
			// The job already reached a terminal state; the update was a
			// no-op. Return its current state.
			if err := s.db.WithContext(ctx).First(&job, req.GetId()).Error; err != nil {
				return nil, grpcErr(err)
			}
			return toProtoJob(&job), nil
		}
		// When the update transitioned the job to a terminal state (F-16),
		// release its concurrency slots so they free for the next job. A job
		// that is not admitted (holds no slots) is a no-op.
		if newStatus, ok := updates["status"].(models.JobStatus); ok && isTerminalJobStatus(newStatus) {
			if err := s.releaseJobSlots(ctx, uint(req.GetId())); err != nil {
				return nil, grpcErr(err)
			}
		}
	}
	if err := s.db.WithContext(ctx).First(&job, req.GetId()).Error; err != nil {
		return nil, grpcErr(err)
	}
	return toProtoJob(&job), nil
}

// ReapJob conditionally marks a job as timed_out: it sets the status to
// timed_out (and the finished timestamp) only if the job is still in a
// non-terminal state (pending or running). It returns whether the job was
// reaped. This is how the scheduler's watchdog reaps a job whose target went
// silent (F-03): a job that already reported a terminal status (succeeded,
// failed, cancelled, or timed_out) is left untouched. The conditional update
// is done atomically with a WHERE clause on the status so a concurrent status
// report from the target cannot be clobbered.
func (s *Server) ReapJob(ctx context.Context, req *dbpb.ReapJobRequest) (*dbpb.ReapJobResponse, error) {
	if req.GetId() == 0 {
		return nil, status.Error(codes.InvalidArgument, "job id is required")
	}
	finishedAt := time.Now().UTC()
	if timestamp := req.GetFinishedAt(); timestamp != nil {
		finishedAt = timestamp.AsTime()
	}
	// NB: a PARKED job (F-13.1) is deliberately NOT reaped: its timeout clock
	// is frozen while parked, so the watchdog must not touch it (the list of
	// reappable statuses below excludes parked).
	result := s.db.WithContext(ctx).
		Model(&models.Job{}).
		Where("id = ? AND status IN ?", req.GetId(), []models.JobStatus{models.JobStatusPending, models.JobStatusRunning, models.JobStatusAwaitingApproval, models.JobStatusAwaitingProceed}).
		Updates(map[string]any{
			"status":      models.JobStatusTimedOut,
			"finished_at": &finishedAt,
			"updated_at":  time.Now().UTC(),
		})
	if result.Error != nil {
		return nil, grpcErr(result.Error)
	}
	if result.RowsAffected > 0 {
		// The job was reaped (timed_out, terminal): release its concurrency
		// slots (F-16) so they free for the next job.
		if err := s.releaseJobSlots(ctx, uint(req.GetId())); err != nil {
			return nil, grpcErr(err)
		}
	}
	return &dbpb.ReapJobResponse{Reaped: result.RowsAffected > 0}, nil
}

// CancelJob conditionally marks a job as cancelled: it sets the status to
// cancelled (and the finished timestamp) only if the job is still in a
// non-terminal state (pending or running). It returns whether the job was
// cancelled. This is how the scheduler's CancelJob RPC persists a cancellation
// (F-05): a job that already reported a terminal status (succeeded, failed,
// cancelled, or timed_out) is left untouched, so cancelling a finished job is
// a no-op. The conditional update is done atomically with a WHERE clause on
// the status so a concurrent status report from the target cannot be
// clobbered.
func (s *Server) CancelJob(ctx context.Context, req *dbpb.CancelJobRequest) (*dbpb.CancelJobResponse, error) {
	if req.GetId() == 0 {
		return nil, status.Error(codes.InvalidArgument, "job id is required")
	}
	finishedAt := time.Now().UTC()
	if timestamp := req.GetFinishedAt(); timestamp != nil {
		finishedAt = timestamp.AsTime()
	}
	result := s.db.WithContext(ctx).
		Model(&models.Job{}).
		Where("id = ? AND status IN ?", req.GetId(), []models.JobStatus{models.JobStatusPending, models.JobStatusRunning, models.JobStatusAwaitingApproval, models.JobStatusAwaitingProceed, models.JobStatusParked}).
		Updates(map[string]any{
			"status":      models.JobStatusCancelled,
			"finished_at": &finishedAt,
			"updated_at":  time.Now().UTC(),
		})
	if result.Error != nil {
		return nil, grpcErr(result.Error)
	}
	if result.RowsAffected > 0 {
		// The job was cancelled (terminal): release its concurrency slots
		// (F-16) so they free for the next job.
		if err := s.releaseJobSlots(ctx, uint(req.GetId())); err != nil {
			return nil, grpcErr(err)
		}
		// F-13.1: finalize any PARKED execution(s) — no worker exists to
		// report the cancellation (the worker evaporated at the gate), so
		// the database does it (mirroring the rejection path's finalization;
		// conditional — immunities hold).
		if err := s.db.WithContext(ctx).Model(&models.JobExecution{}).
			Where("job_id = ? AND status = ?", req.GetId(), models.JobStatusParked).
			Updates(map[string]any{
				"status":      models.JobStatusCancelled,
				"finished_at": &finishedAt,
				"updated_at":  time.Now().UTC(),
			}).Error; err != nil {
			return nil, grpcErr(err)
		}
	}
	return &dbpb.CancelJobResponse{Cancelled: result.RowsAffected > 0}, nil
}

// SkipJob conditionally marks a job as skipped: it sets the status to
// skipped (and the finished timestamp) only if the job is still pending (has
// not started). It returns whether the job was skipped. This is how the
// scheduler's dependency resolver marks a job skipped when one of its
// dependencies did not succeed (F-06): a job that already started (or
// finished) is left untouched. The conditional update is done atomically
// with a WHERE clause on the status so a concurrent dispatch/status report
// cannot be clobbered.
func (s *Server) SkipJob(ctx context.Context, req *dbpb.SkipJobRequest) (*dbpb.SkipJobResponse, error) {
	if req.GetId() == 0 {
		return nil, status.Error(codes.InvalidArgument, "job id is required")
	}
	finishedAt := time.Now().UTC()
	if timestamp := req.GetFinishedAt(); timestamp != nil {
		finishedAt = timestamp.AsTime()
	}
	result := s.db.WithContext(ctx).
		Model(&models.Job{}).
		Where("id = ? AND status = ?", req.GetId(), models.JobStatusPending).
		Updates(map[string]any{
			"status":      models.JobStatusSkipped,
			"finished_at": &finishedAt,
			"updated_at":  time.Now().UTC(),
		})
	if result.Error != nil {
		return nil, grpcErr(result.Error)
	}
	if result.RowsAffected > 0 {
		// The job was skipped (terminal): release its concurrency slots
		// (F-16) so they free for the next job.
		if err := s.releaseJobSlots(ctx, uint(req.GetId())); err != nil {
			return nil, grpcErr(err)
		}
	}
	return &dbpb.SkipJobResponse{Skipped: result.RowsAffected > 0}, nil
}

// ResolveApproval records the outcome of a job's approval gate (F-13): it sets
// the approval decision, actor, and timestamp only if the job is still in the
// awaiting_approval state. It returns whether the job was resolved. This is
// how the API's approve/reject endpoints persist a user's decision: a job that
// is no longer awaiting approval (it was cancelled, or the gate was already
// resolved) is left untouched, so a late decision is a no-op. The conditional
// update is done atomically with a WHERE clause on the status so a concurrent
// cancellation or a second decision cannot be clobbered.
func (s *Server) ResolveApproval(ctx context.Context, req *dbpb.ResolveApprovalRequest) (*dbpb.ResolveApprovalResponse, error) {
	if req.GetJobId() == 0 {
		return nil, status.Error(codes.InvalidArgument, "job id is required")
	}
	if req.GetDecision() != "approved" && req.GetDecision() != "rejected" {
		return nil, status.Error(codes.InvalidArgument, "decision must be \"approved\" or \"rejected\"")
	}
	decidedAt := time.Now().UTC()
	if timestamp := req.GetDecidedAt(); timestamp != nil {
		decidedAt = timestamp.AsTime()
	}
	// Resolving the gate also moves the job out of the awaiting_approval state:
	// an approval means the job is running again (the target continues its
	// remaining steps), and a rejection means the job has failed (the target's
	// approval step fails and it reports failed). Recording the status here
	// (rather than waiting for the target's final report) keeps the UI from
	// showing "awaiting approval" for the whole post-approval run.
	//
	// F-13.1: a PARKED job (the worker evaporated at the gate) resolves the
	// same way — BUT the status flip differs by pose:
	//   - LEADING-EDGE gate (no execution ever ran: the job was dispatched
	//     straight to awaiting_approval, F-13.1 slice 2): approval flips the
	//     job to PENDING so the ordinary dispatch/pull machinery picks it up
	//     (a worker spawns THEN); rejection fails it outright.
	//   - PARKED gate (mid-job: the worker parked with a checkpoint): approval
	//     leaves the job PARKED — the wake-up (ResumeExecution + the resume
	//     worker) is orchestrated by the API/scheduler AFTER the decision is
	//     durable; flipping here would race the orchestrator. Rejection fails
	//     the job AND finalizes the parked execution (no worker to report).
	// The two poses are distinguished by the presence of a PARKED execution
	// for the job's current attempt.
	var job models.Job
	if err := s.db.WithContext(ctx).First(&job, req.GetJobId()).Error; err != nil {
		return nil, grpcErr(err)
	}
	updates := map[string]any{
		"approval_decision":   req.GetDecision(),
		"approval_actor":      req.GetActor(),
		"approval_decided_at": &decidedAt,
		"approval_reason":     req.GetReason(),
		"updated_at":          time.Now().UTC(),
	}
	fromStates := []models.JobStatus{models.JobStatusAwaitingApproval}
	if req.GetDecision() == "approved" {
		updates["status"] = models.JobStatusRunning
	} else { // rejected
		updates["status"] = models.JobStatusFailed
		updates["finished_at"] = &decidedAt
	}
	// Pose detection: does a PARKED execution exist for this job? (A parked
	// execution exists ONLY for the job's current attempt — the park is
	// attempt-scoped — so the attempt filter is unnecessary.)
	var parkedExecs int64
	if err := s.db.WithContext(ctx).Model(&models.JobExecution{}).
		Where("job_id = ? AND status = ?", req.GetJobId(), models.JobStatusParked).
		Count(&parkedExecs).Error; err != nil {
		return nil, grpcErr(err)
	}
	parkedPose := parkedExecs > 0
	// LEADING-EDGE pose (F-13.1): the job was dispatched STRAIGHT to
	// awaiting_approval (SynthesizeLeadingEdgeGate) — NO execution ever
	// existed for it. Approval flips it BACK TO PENDING so the ordinary
	// dispatch/pull machinery picks it up (a worker spawns THEN); rejection
	// fails it outright (the default flip below). The pose is recognized by
	// the SYNTHEISZED GATE'S FINGERPRINT: the fixed environment-gate step
	// name, or a gate step recorded on a job with NO execution for its
	// current attempt (an authored head gate — a mid-job gate always HAS an
	// execution, the worker that reported the gate). A job that entered
	// awaiting_approval through any other path (a plain status report) keeps
	// the classic approved→running flip.
	var anyExecs int64
	if err := s.db.WithContext(ctx).Model(&models.JobExecution{}).
		Where("job_id = ? AND attempt = ?", req.GetJobId(), job.Attempt).
		Count(&anyExecs).Error; err != nil {
		return nil, grpcErr(err)
	}
	leadingEdgePose := job.ApprovalStep == "environment-approval" ||
		(anyExecs == 0 && job.ApprovalStep != "")
	if leadingEdgePose && req.GetDecision() == "approved" {
		updates["status"] = models.JobStatusPending
	}
	if parkedPose {
		// The job row is PARKED (the park flipped it); resolve from there.
		fromStates = []models.JobStatus{models.JobStatusParked}
		if req.GetDecision() == "approved" {
			// Leave the job PARKED: the orchestrator wakes it (ResumeExecution
			// flips job+execution to running and the resume worker spawns).
			delete(updates, "status")
		}
	}
	result := s.db.WithContext(ctx).
		Model(&models.Job{}).
		Where("id = ? AND status IN ?", req.GetJobId(), fromStates).
		Updates(updates)
	if result.Error != nil {
		return nil, grpcErr(result.Error)
	}
	resolved := result.RowsAffected > 0
	if resolved && parkedPose && req.GetDecision() == "rejected" {
		// Finalize the parked execution(s): no worker exists to report the
		// rejection, so the database does it (conditional — immunities hold).
		if err := s.db.WithContext(ctx).Model(&models.JobExecution{}).
			Where("job_id = ? AND status = ?", req.GetJobId(), models.JobStatusParked).
			Updates(map[string]any{
				"status":      models.JobStatusFailed,
				"finished_at": &decidedAt,
				"updated_at":  time.Now().UTC(),
			}).Error; err != nil {
			return nil, grpcErr(err)
		}
	}
	return &dbpb.ResolveApprovalResponse{Resolved: resolved}, nil
}

// SynthesizeLeadingEdgeGate synthesizes a LEADING-EDGE approval gate for a
// job (F-13.1): when the job's spec leads with an approval step (a
// pipeline-authored head gate) or its environment requires approval (F-17 —
// the job's own override deciding, exactly the precedence the API's hydration
// applies), the job is flipped from pending to awaiting_approval WITHOUT EVER
// SPAWNING A WORKER: the gate is reviewed against a job that has never
// executed. Approval flips the job back to pending (the ordinary dispatch /
// pull machinery takes it from there); rejection fails it.
//
// Detection is ATOMIC with the flip (a single conditional UPDATE guarded by
// status = pending), so a concurrent start (StartJobExecution) or resolution
// wins gracefully: the job is no longer pending and the synthesis is a no-op.
// The gate's identity (step name, approvers, quorum) is recorded on the job
// exactly as a worker's ReportAwaitingApproval would, so the UI and the
// decision-time authorization resolve it identically.
func (s *Server) SynthesizeLeadingEdgeGate(ctx context.Context, req *dbpb.SynthesizeLeadingEdgeGateRequest) (*dbpb.SynthesizeLeadingEdgeGateResponse, error) {
	if req.GetJobId() == 0 {
		return nil, status.Error(codes.InvalidArgument, "job_id is required")
	}
	db := s.db.WithContext(ctx)
	var job models.Job
	if err := db.First(&job, req.GetJobId()).Error; err != nil {
		return nil, grpcErr(err)
	}
	// Only a PENDING job is synthesized: a job that already started (or
	// reached a terminal state) has either run its gate or moved on.
	if job.Status != models.JobStatusPending {
		return &dbpb.SynthesizeLeadingEdgeGateResponse{Synthesized: false}, nil
	}
	// Detect the leading-edge gate. Two shapes qualify (F-13.1):
	//   1. an AUTHORED head gate — the spec's FIRST step is an approval step;
	//   2. an ENVIRONMENT gate — the environment requires approval (the job's
	//      own override deciding), which the API synthesizes at hydration; the
	//      dispatcher synthesizes it here so the job never dispatches.
	// A mid-job gate (an approval step behind other steps) does NOT qualify:
	// the job runs its prior steps and parks at the gate at runtime (slice 3).
	gate, ok := s.leadingEdgeGate(ctx, &job)
	if !ok {
		return &dbpb.SynthesizeLeadingEdgeGateResponse{Synthesized: false}, nil
	}
	now := time.Now().UTC()
	// The flip is CONDITIONAL on the job still being pending: a concurrent
	// start (StartJobExecution) or resolution wins gracefully — the job is no
	// longer pending and RowsAffected is 0. The gate fields ride the SAME
	// update, written through the model's REFLECTED fields (a raw map would
	// bypass GORM's field serializer for ApprovalApprovers, a JSON column —
	// the same lesson as ParkExecution's checkpoint).
	patch := &models.Job{
		Status:              models.JobStatusAwaitingApproval,
		ApprovalMessage:     gate.Message,
		ApprovalApprovers:   gate.Approvers,
		ApprovalQuorum:      gate.Quorum,
		ApprovalStep:        gate.Step,
		ApprovalRequestedAt: &now,
		UpdatedAt:           now,
	}
	result := db.Model(&models.Job{}).
		Where("id = ? AND status = ?", req.GetJobId(), models.JobStatusPending).
		Select("Status", "ApprovalMessage", "ApprovalApprovers", "ApprovalQuorum", "ApprovalStep", "ApprovalRequestedAt", "UpdatedAt").
		Updates(patch)
	if result.Error != nil {
		return nil, grpcErr(result.Error)
	}
	if result.RowsAffected == 0 {
		return &dbpb.SynthesizeLeadingEdgeGateResponse{Synthesized: false}, nil
	}
	return &dbpb.SynthesizeLeadingEdgeGateResponse{Synthesized: true}, nil
}

// leadingEdgeGate describes a synthesized leading-edge gate (F-13.1): the
// gate step's identity and the message shown to the reviewer.
type leadingEdgeGate struct {
	// Step is the gate step's name (the authored head step's name, or the
	// fixed synthesized name for an environment gate).
	Step string
	// Message is the gate message shown to the reviewer (rendered against the
	// EMPTY context for an environment gate — nothing has run).
	Message string
	// Approvers are the gate's approver references (F-27), from the authored
	// head step's params; empty for an environment gate.
	Approvers []string
	// Quorum is the gate's quorum depth (F-27), from the authored head step's
	// params; zero for an environment gate.
	Quorum int
}

// leadingEdgeGate examines a pending job and reports its leading-edge gate
// (F-13.1): the spec's FIRST step when it is an approval step (an authored
// head gate), or the environment's synthesized gate when the environment
// requires approval (the job's override deciding — the same precedence the
// API's hydration applies). ok is false when neither qualifies (the job
// dispatches ordinarily) — including a MISSING environment (fail-open, the
// hydration's posture) and a mid-job approval step (runtime parking owns
// those).
func (s *Server) leadingEdgeGate(ctx context.Context, job *models.Job) (leadingEdgeGate, bool) {
	steps := job.Spec.Steps
	if len(steps) > 0 && steps[0].Type == "approval" {
		// An authored head gate. The step's identity is POSITIONAL (the
		// compiled spec carries no step names — the executor addresses an
		// unnamed step as "step<i>"), so the gate step is recorded as "step0".
		gate := leadingEdgeGate{Step: "step0"}
		head := steps[0]
		if pv, ok := head.Params["message"]; ok && pv.String != "" {
			// RENDER the message (F-13.1): no worker ever runs for a
			// leading-edge gate, so NOTHING else would render it — the
			// reviewer would stare at the raw template. Rendered against the
			// EMPTY-context shape the executor uses for a head step (the
			// step's env, the job's identity, the run's params/identity);
			// secrets are NOT available here (the API alone decrypts — the
			// topology rule), so a message referencing one falls back to the
			// RAW template (the worker's re-report at dispatch renders it
			// fully). A render ERROR falls back to the raw message too.
			gate.Message = renderLeadingEdgeMessage(job, head, pv.String)
		}
		if pv, ok := head.Params["approvers"]; ok {
			gate.Approvers = pv.Strings
		}
		if pv, ok := head.Params["quorum"]; ok {
			if k, err := strconv.Atoi(strings.TrimSpace(pv.String)); err == nil && k > 0 {
				gate.Quorum = k
			}
		}
		return gate, true
	}
	if job.Environment == "" {
		return leadingEdgeGate{}, false
	}
	var env models.Environment
	if err := s.db.WithContext(ctx).Where("name = ?", job.Environment).First(&env).Error; err != nil {
		// The environment is missing (deleted, or unreadable): fail OPEN —
		// the job dispatches without a gate (the hydration's posture).
		return leadingEdgeGate{}, false
	}
	requires := env.RequiresApproval
	switch job.Approval {
	case models.ApprovalPolicyNone:
		requires = false
	case models.ApprovalPolicyRequired:
		requires = true
	}
	if !requires {
		return leadingEdgeGate{}, false
	}
	// The synthesized environment gate carries the FIXED step name (F-27),
	// matching the API's hydration-time synthesis, and a plain (non-template)
	// message: nothing has run, so there is no context to interpolate against.
	return leadingEdgeGate{
		Step:    "environment-approval",
		Message: fmt.Sprintf("Approve deployment of job %q to environment %q", job.Name, job.Environment),
	}, true
}

// renderLeadingEdgeMessage renders an authored head gate's message template
// (F-13.1) against the EMPTY-context shape the executor uses for a head step:
// the step's own env, the job's identity ("job"), the run's parameter values
// ("params"), and the run's identity ("run"). No worker ever runs for a
// leading-edge gate, so nothing else would render the message — the reviewer
// would stare at the raw template. SECRETS ARE NOT AVAILABLE HERE (the API
// alone decrypts — the topology rule): a message referencing a secret fails
// to render and falls back to the RAW template (the worker's re-report at
// dispatch renders it fully, secrets included). Same fallback for any other
// render error — the raw message is informative, a failed synthesis is not.
func renderLeadingEdgeMessage(job *models.Job, head models.JobStep, raw string) string {
	data := make(map[string]any, len(head.Env)+4)
	for k, v := range head.Env {
		data[k] = v
	}
	data["steps"] = map[string]any{}
	data["jobs"] = map[string]any{}
	data["job"] = struct {
		ID     int64
		Name   string
		Status string
	}{ID: int64(job.ID), Name: job.Name, Status: string(models.JobStatusPending)}
	data["params"] = job.RunParams
	data["run"] = struct {
		ID          int64
		PipelineID  int64
		Trigger     string
		TriggerName string
	}{
		ID:          derefUint(job.RunID),
		PipelineID:  derefUint(job.PipelineID),
		Trigger:     job.TriggerType,
		TriggerName: job.TriggerName,
	}
	tmpl, err := template.New("leading-edge-message").Option("missingkey=error").Parse(raw)
	if err != nil {
		return raw
	}
	var buf strings.Builder
	if err := tmpl.Execute(&buf, data); err != nil {
		return raw
	}
	return buf.String()
}

// derefUint safely dereferences a nullable uint pointer (0 when nil).
func derefUint(u *uint) int64 {
	if u == nil {
		return 0
	}
	return int64(*u)
}

// ClaimJob atomically claims a pending job for execution (F-23): it sets the
// status to running (and the started timestamp) only if the job is still
// pending. It returns whether the job was claimed. This is how an agent (or
// the API on an agent's behalf) takes ownership of a job it picked up via the
// pull path or a push nudge: the conditional update is atomic, so a job
// delivered by both push and pull is claimed exactly once and the duplicate is
// a no-op.
func (s *Server) ClaimJob(ctx context.Context, req *dbpb.ClaimJobRequest) (*dbpb.ClaimJobResponse, error) {
	if req.GetId() == 0 {
		return nil, status.Error(codes.InvalidArgument, "job id is required")
	}
	startedAt := time.Now().UTC()
	if timestamp := req.GetStartedAt(); timestamp != nil {
		startedAt = timestamp.AsTime()
	}
	result := s.db.WithContext(ctx).
		Model(&models.Job{}).
		Where("id = ? AND status = ?", req.GetId(), models.JobStatusPending).
		Updates(map[string]any{
			"status":     models.JobStatusRunning,
			"started_at": &startedAt,
			"updated_at": time.Now().UTC(),
		})
	if result.Error != nil {
		return nil, grpcErr(result.Error)
	}
	return &dbpb.ClaimJobResponse{Claimed: result.RowsAffected > 0}, nil
}

// ListPendingByGroup returns the pending jobs that target the given agent
// group (F-23), or — when the caller names environments (F-17) — that target
// one of them. This is the pull path: an agent (or the API on its behalf)
// polls it to pick up jobs that were published while it was unreachable, so
// no job is stranded pending. Filtering in the database keeps the poll from
// pulling every pending job over the wire as the system grows. A job that
// targets an environment the agent belongs to is returned even when its
// target group differs from the agent's group; the authoritative target-group
// intersection is enforced when the agent starts the job (StartJobExecution).
//
// PIPELINE DEFINITION rows (F-08: definitions are stored as Job rows) are
// EXCLUDED HERE AT THE QUERY LEVEL (run_id IS NULL AND pipeline_id IS NOT
// NULL): a definition is a template, never a work item — it stays pending
// FOREVER and is only instantiated when a run triggers it. Offering it to
// the pull path merely burned an RPC + a guaranteed decline per agent per
// second (StartJobExecution's definition-row guard remained as the
// authoritative edge-case cover). Separating definitions into their own
// table is a future refactor (F-31).
func (s *Server) ListPendingByGroup(ctx context.Context, req *dbpb.ListPendingByGroupRequest) (*dbpb.ListJobsResponse, error) {
	// Every pending job row is a work item: pipeline job DEFINITIONS live in
	// their own table (F-31 §1) and never appear here, so no definition
	// exclusion is needed (formerly: WHERE run_id IS NOT NULL OR pipeline_id
	// IS NULL — retired with the split).
	db := s.db.WithContext(ctx).Model(&models.Job{}).Where("status = ?", models.JobStatusPending)
	// A pending job is relevant to the caller when it targets the caller's
	// group (pre-F-17) or one of the caller's environments (F-17). The two
	// are OR'd: an agent that serves an environment picks up its jobs even
	// when the environment's target group differs from the agent's own group.
	var conds []string
	var args []any
	if group := req.GetGroup(); group != "" {
		conds = append(conds, "target_group = ?")
		args = append(args, group)
	}
	if envs := req.GetEnvironments(); len(envs) > 0 {
		conds = append(conds, "environment IN ?")
		args = append(args, envs)
	}
	if len(conds) == 0 {
		// The caller names neither a group nor an environment: nothing matches.
		return &dbpb.ListJobsResponse{}, nil
	}
	db = db.Where("("+strings.Join(conds, " OR ")+")", args...)
	var jobs []models.Job
	if err := db.Order("id").Find(&jobs).Error; err != nil {
		return nil, grpcErr(err)
	}
	response := &dbpb.ListJobsResponse{}
	for i := range jobs {
		response.Jobs = append(response.Jobs, toProtoJob(&jobs[i]))
	}
	return response, nil
}

// StartJobExecution records that the calling agent has started running a job
// (fan-out): it creates the agent's JobExecution for the job's current
// attempt and marks the job running. A job that targets an agent group runs on
// every agent in the group; each agent's run is a separate execution, so the
// start is not exclusive (unlike the old single-claim work queue).
//
// The start is rejected (started=false) when the job is no longer pending — it
// reached a terminal state, or it is not targeted at the agent's group — so a
// job that finished before a slow agent started it is not run. The execution
// row is created only when the job is still pending and the job is marked
// running, so a job that is already running (started by another agent) still
// gets a fresh execution row for this agent (fan-out), but a job that is
// terminal does not.
func (s *Server) StartJobExecution(ctx context.Context, req *dbpb.StartJobExecutionRequest) (*dbpb.StartJobExecutionResponse, error) {
	if req.GetJobId() == 0 {
		return nil, status.Error(codes.InvalidArgument, "job_id is required")
	}
	if req.GetAgentName() == "" {
		return nil, status.Error(codes.InvalidArgument, "agent_name is required")
	}
	db := s.db.WithContext(ctx)
	var job models.Job
	if err := db.First(&job, req.GetJobId()).Error; err != nil {
		return nil, grpcErr(err)
	}
	// Hydrate the job's labels (F-29) from the Label table: the execution's tag
	// set is the job's base label set merged with the agent's labels.
	job.Labels = loadLabels(db, models.LabelOwnerJob, job.ID)
	// A job that has reached a terminal state is not started. A job that is
	// still pending or running is started: for fan-out, several agents in the
	// group each start their own execution, so the start is allowed even after
	// the first agent has marked the job running.
	if isTerminalJobStatus(job.Status) {
		return &dbpb.StartJobExecutionResponse{Started: false}, nil
	}
	// THE RESUME FLAVOR (F-13.1): the caller HOLDS a PARKED execution for
	// this (job, agent, attempt) and the gate has been APPROVED — revive THAT
	// execution instead of starting a fresh one. The pose is AUTO-DETECTED
	// (the wake-up nudge carries only the job id — the agent cannot know the
	// pose — so the request's flag is ADVISORY: the caller's own parked
	// execution's existence + the durable approval decide). Placement BEFORE
	// the routing gates is deliberate: HOLDING a parked execution for
	// (job, agent, attempt) is itself the authorization — only the agent that
	// parked can revive it — so the resume lane does not depend on the
	// group/environment routing (an ephemeral-parked job has no target group,
	// yet its owner must still be able to resume). Revival is transactional
	// with the park duration's banking (the same arithmetic ResumeExecution
	// performs); the fresh job token is minted by the API after the start.
	//
	// ELIGIBILITY IS KEYED ON THE CALLER'S OWN PARKED EXECUTION, NOT THE JOB
	// ROW'S STATUS (F-13.1 fan-out fix): in a fan-out job EACH agent parks its
	// own execution, and the FIRST agent to wake flips the JOB ROW out of
	// parked (back to running) — so a job-row-keyed gate would LOCK OUT every
	// sibling whose start arrives afterwards (its execution stays parked
	// forever; the job hangs running with a phantom parked execution — the
	// witnessed deadlock). Holding a parked execution for the coordinate is the
	// durable, per-agent truth; the job row is shared and mutated by rivals.
	// The job row's status is consulted ONLY to recognize the "still parked,
	// nobody woke yet" pose (so an UNDECIDED park declines below) — never to
	// veto a legitimately-parked caller.
	if job.ApprovalDecision == "approved" {
		var parkedCount int64
		if err := db.Model(&models.JobExecution{}).
			Where("job_id = ? AND agent_name = ? AND attempt = ? AND status = ?",
				req.GetJobId(), req.GetAgentName(), job.Attempt, models.JobStatusParked).
			Count(&parkedCount).Error; err != nil {
			return nil, grpcErr(err)
		}
		if parkedCount > 0 {
			return s.resumeJobExecution(ctx, req, &job)
		}
	}
	// A PARKED job whose gate is NOT durably approved must not start: the
	// wake-up lane (above) is the ONLY sanctioned way out of a park, and it
	// requires the decision. Without this guard a stray pull-path start (an
	// agent's periodic poll of a job it still holds an execution for) would
	// fall through to the fresh-start lane BELOW — tripping the
	// duplicate-episode guard (a parked execution EXISTS at the coordinate)
	// and declining opaquely, leaving the job wedged in parked/pending limbo
	// with nobody owning the wake-up (the witness: approving "within a bit"
	// never escaping the gate — the decision landed, the nudge raced the poll,
	// and the job sat). Decline plainly: the scheduler's nudge (or the agent's
	// own resume-directive poll) owns the wake. (Reachable only while the job
	// row is still parked — once any rival wakes, the job row leaves parked
	// and a still-parked caller is caught by the resume lane ABOVE regardless
	// of the decision having landed.)
	if job.Status == models.JobStatusParked {
		return &dbpb.StartJobExecutionResponse{Started: false}, nil
	}
	// The DUPLICATE-EPISODE guard (an execution exists for this
	// (job, agent, attempt) while the job is not pending ⇒ a duplicate
	// delivery) is enforced INSIDE the start transaction below, where it is
	// atomic with the execution insert and the concurrency toll.
	//
	// A job still HOLDING DEPENDENCIES (depends_on non-empty) is owned by the
	// scheduler's dependency resolver (F-06/F-08), not by the pull path: the
	// resolver releases it (clearing depends_on and, for a branch job,
	// capturing the dependencies' terminal observations, F-22) exactly once,
	// and only then may an agent start it. Rejecting the start here is the
	// AUTHORITATIVE guard against an agent stealing a held job from the pull
	// path (ListPendingByGroup offers every pending job in the group; without
	// this gate an agent could start a job whose dependencies have not been
	// adjudicated — running it with stale/absent upstream data).
	if len(job.DependsOn) > 0 {
		return &dbpb.StartJobExecutionResponse{Started: false}, nil
	}
	// (Formerly a PIPELINE-DEFINITION guard lived here — definitions worn
	// Job rows and had to be declined at the edge. F-31 §1 retired the
	// borrowing: definitions live in their own table and are never handed to
	// this RPC.)
	if job.Environment != "" {
		// The job targets an environment (F-17): only an agent that belongs to
		// the environment (intersected with the environment's target group when
		// one is set) may start it. An agent that does not serve the
		// environment is rejected, so a job delivered to the wrong agent is
		// not run. This is the authoritative routing gate for environment
		// jobs.
		if !s.agentServesEnvironment(ctx, req.GetAgentName(), job.Environment) {
			return &dbpb.StartJobExecutionResponse{Started: false}, nil
		}
	} else if job.TargetGroup == "" {
		// A job with an empty target group and no environment runs on an
		// ephemeral worker, not on a long-lived agent; an agent starting it is
		// a no-op.
		return &dbpb.StartJobExecutionResponse{Started: false}, nil
	}
	startedAt := time.Now().UTC()
	if timestamp := req.GetStartedAt(); timestamp != nil {
		startedAt = timestamp.AsTime()
	}
	// The execution's combined labels (F-29) are the job instance's base label set
	// (pipeline + job + environment + agent group) merged with the labels of the
	// agent that runs this execution (the agent's labels win on a key
	// collision). A fan-out job's each-agent execution thus carries that
	// agent's own labels. An agent with no labels contributes nothing.
	executionLabels := job.Labels
	if agentLabels := s.agentLabels(ctx, req.GetAgentName()); len(agentLabels) > 0 {
		executionLabels = combineLabels(job.Labels, agentLabels)
	}
	// THE START PAYS THE CONCURRENCY TOLL (F-16, tightened 2026-11-11): the
	// duplicate-episode guard, the slot acquisition, the execution insert,
	// and the pending→running flip all happen in ONE transaction. Before
	// this tightening the toll was charged only on the SCHEDULER's dispatch
	// path (tryAdmit) — the agent's PULL path (ListPendingByGroup offers
	// every pending job; StartJobExecution was the only arbiter) walked
	// straight past a held job and started it WITHOUT PAYING: the "premature slot
	// release" phantoms (F-31) were in fact uncharged admissions, witnessed
	// deterministically in the 2026-11-11 12-metrics solo run (queue jobs
	// started 1–6 s into a 60 s holder's sleep with
	// concurrency_admitted=0). Declines (duplicate / blocked) return
	// Started:false — the caller re-polls, and the admission loop's push
	// delivers promptly on release.
	var (
		execution   *models.JobExecution
		declined    bool
		blockedList []string
	)
	err := db.Transaction(func(tx *gorm.DB) error {
		var fresh models.Job
		if err := tx.First(&fresh, req.GetJobId()).Error; err != nil {
			return grpcErr(err)
		}
		if isTerminalJobStatus(fresh.Status) {
			declined = true
			return nil
		}
		// Atomic duplicate-episode guard: an execution exists AND the job is
		// NOT pending ⇒ a duplicate delivery (queued push nudges overtaking
		// the first start; the poll re-listing). The discriminator is the
		// job's PENDING state because a rerun is the ONLY legitimate path
		// that re-opens a used coordinate (RerunJob resets the job to
		// pending); a retry BUMPS the attempt (a fresh coordinate with no
		// execution yet), so it never meets this guard. Declined, not
		// errored: the duplicate is a delivery artifact, not a client fault.
		var existingExecs int64
		if err := tx.Model(&models.JobExecution{}).
			Where("job_id = ? AND agent_name = ? AND attempt = ?",
				req.GetJobId(), req.GetAgentName(), fresh.Attempt).
			Count(&existingExecs).Error; err != nil {
			return grpcErr(err)
		}
		if existingExecs > 0 && fresh.Status != models.JobStatusPending {
			declined = true
			// Breadcrumb (rare by construction — a duplicate delivery, not
			// steady state): without this, a recurrence of the 2026-11-07
			// flake is invisible in the database service's logs and the
			// diagnosis turns archaeological again. The metric (nil-safe)
			// is the dashboards' version of the same breadcrumb.
			s.log().Info("database: declined duplicate job start (episode already underway)",
				"job", req.GetJobId(), "agent", req.GetAgentName(),
				"attempt", fresh.Attempt, "job_status", fresh.Status)
			s.metrics.IncDuplicateStartsDeclined()
			return nil
		}
		// THE TOLL: charge the job's slots (idempotent when already
		// admitted — the scheduler's pre-admission or a fan-out sibling
		// pays once).
		blocked, err := s.acquireSlotsTx(tx, ctx, &fresh)
		if err != nil {
			return err
		}
		if len(blocked) > 0 {
			declined = true
			blockedList = blocked
			return nil
		}
		execution = &models.JobExecution{
			JobID:     uint(req.GetJobId()),
			AgentName: req.GetAgentName(),
			Attempt:   fresh.Attempt,
			Status:    models.JobStatusRunning,
			StartedAt: &startedAt,
			Labels:    executionLabels,
		}
		if err := tx.Create(execution).Error; err != nil {
			// Defense in depth (F-30.4 slice 3): the unique ACTIVE-coordinate
			// index (uk_job_execution_active_coordinate) rejects two racers
			// that BOTH passed the Count guard above (each saw zero active
			// rows, then both tried to insert). Decline ROUTINELY — the same
			// shape as the guard's decline: the caller re-polls and the
			// winner's start proceeded; the loser's job is already running.
			if isActiveCoordinateViolation(err) {
				s.log().Info("database: start declined (active coordinate held by a racer)",
					"job", req.GetJobId(), "agent", req.GetAgentName(),
					"attempt", fresh.Attempt)
				s.metrics.IncDuplicateStartsDeclined()
				declined = true
				return nil
			}
			return grpcErr(err)
		}
		// The execution's combined labels (F-29) are written to the Label
		// table (owner_type "job_execution"); the in-memory field is not a
		// column.
		if err := replaceLabels(tx, models.LabelOwnerJobExecution, execution.ID, executionLabels); err != nil {
			return grpcErr(err)
		}
		// Mark the job running (best-effort: it is already running if another
		// agent started it first; the conditional update is a no-op then).
		now := time.Now().UTC()
		if err := tx.Model(&models.Job{}).
			Where("id = ? AND status = ?", req.GetJobId(), models.JobStatusPending).
			Updates(map[string]any{
				"status":     models.JobStatusRunning,
				"started_at": &startedAt,
				"updated_at": &now,
			}).Error; err != nil {
			return grpcErr(err)
		}
		return nil
	})
	if errors.Is(err, errConcurrencyBlocked) {
		// Lost the last slot to a concurrent writer: decline (the caller
		// re-polls; the slot frees on the holder's terminal release).
		s.log().Info("database: start declined (concurrency held)",
			"job", req.GetJobId(), "agent", req.GetAgentName(), "blocked_by", blockedList)
		return &dbpb.StartJobExecutionResponse{Started: false}, nil
	}
	if err != nil {
		return nil, err
	}
	if declined {
		if len(blockedList) > 0 {
			s.log().Info("database: start declined (concurrency held)",
				"job", req.GetJobId(), "agent", req.GetAgentName(), "blocked_by", blockedList)
		}
		return &dbpb.StartJobExecutionResponse{Started: false}, nil
	}
	return &dbpb.StartJobExecutionResponse{Started: true, Execution: toProtoJobExecution(execution)}, nil
}

// resumeJobExecution is the RESUME FLAVOR of StartJobExecution (F-13.1): the
// job's execution is PARKED at an approval gate and the gate has been
// APPROVED — revive the parked execution instead of starting a fresh one.
// The revival is transactional: the execution flips back to RUNNING (the
// park duration joining ParkedTotal — the clock-freeze bookkeeping), the job
// flips back to RUNNING (conditional on parked — a simultaneous terminal
// report loses gracefully), and the checkpoint STAYS on the execution (the
// resume worker's replay fuel, read back through GetJob). The duplicate-
// episode guard does NOT apply (the parked execution IS the episode); a
// resume that finds no parked execution (already revived, or never parked)
// declines plainly.
func (s *Server) resumeJobExecution(ctx context.Context, req *dbpb.StartJobExecutionRequest, job *models.Job) (*dbpb.StartJobExecutionResponse, error) {
	if isTerminalJobStatus(job.Status) {
		return &dbpb.StartJobExecutionResponse{Started: false}, nil
	}
	now := time.Now().UTC()
	var (
		execution *models.JobExecution
		resumed   bool
	)
	err := s.db.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		var parked models.JobExecution
		if err := tx.Where("job_id = ? AND agent_name = ? AND attempt = ? AND status = ?",
			req.GetJobId(), req.GetAgentName(), job.Attempt, models.JobStatusParked).
			Order("id DESC").First(&parked).Error; err != nil {
			if errors.Is(err, gorm.ErrRecordNotFound) {
				return nil // not parked: decline below
			}
			return grpcErr(err)
		}
		// Bank the park duration (the same arithmetic ResumeExecution performs:
		// the parked time joins ParkedTotal so the NEXT park's elapsed
		// computation subtracts it).
		parkedTotal := parked.ParkedTotal
		if parked.ParkedAt != nil {
			if d := now.Sub(*parked.ParkedAt); d > 0 {
				parkedTotal += d
			}
		}
		res := tx.Model(&models.JobExecution{}).
			Where("id = ? AND status = ?", parked.ID, models.JobStatusParked).
			Updates(map[string]any{
				"status":       models.JobStatusRunning,
				"parked_total": parkedTotal,
				"updated_at":   now,
			})
		if res.Error != nil {
			return grpcErr(res.Error)
		}
		if res.RowsAffected == 0 {
			return nil // a concurrent revival won: decline below
		}
		// Reload the revived execution (labels et al. intact; the checkpoint
		// stays as the resume directive's fuel).
		var revived models.JobExecution
		if err := tx.First(&revived, parked.ID).Error; err != nil {
			return grpcErr(err)
		}
		execution = &revived
		resumed = true
		// Flip the job back to running (conditional on parked — a simultaneous
		// terminal report loses gracefully).
		if err := tx.Model(&models.Job{}).
			Where("id = ? AND status = ?", req.GetJobId(), models.JobStatusParked).
			Updates(map[string]any{
				"status":     models.JobStatusRunning,
				"updated_at": now,
			}).Error; err != nil {
			return grpcErr(err)
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	if !resumed {
		// Not parked (already revived by a racing twin, or never parked): the
		// caller re-polls; nothing to do.
		return &dbpb.StartJobExecutionResponse{Started: false}, nil
	}
	return &dbpb.StartJobExecutionResponse{Started: true, Execution: toProtoJobExecution(execution)}, nil
}

// isActiveCoordinateViolation recognizes a UNIQUE CONSTRAINT VIOLATION raised
// by the uk_job_execution_active_coordinate index (F-30.4 slice 3) — the
// defense-in-depth edge where TWO racers both passed the Count guard and
// both attempted to insert the same active (job, agent, attempt) coordinate.
// Matched by MESSAGE CONTENT (driver-portable): modern SQLite phrases it as
// "UNIQUE constraint failed: index 'uk_job_execution_active_coordinate'" and
// PostgreSQL as "duplicate key value violates unique constraint
// \"uk_job_execution_active_coordinate\"" — BOTH cite the index name, so
// requiring it keeps a DIFFERENT unique violation (the Label owner/key
// index, the step-completion index, ...) from being mistaken for ours.
func isActiveCoordinateViolation(err error) bool {
	if err == nil {
		return false
	}
	msg := strings.ToLower(err.Error())
	return strings.Contains(msg, "unique") && strings.Contains(msg, jobExecutionActiveIndexName)
}

// agentServesEnvironment reports whether the named agent is a valid target
// for a job that targets the named environment (F-17): the agent must belong
// to the environment (its declared membership), and, when the environment
// names a target group, the agent must also be in that group. A missing
// agent or environment is not a valid target.
func (s *Server) agentServesEnvironment(ctx context.Context, agentName, environment string) bool {
	db := s.db.WithContext(ctx)
	var agent models.Agent
	if err := db.Where("name = ?", agentName).First(&agent).Error; err != nil {
		return false
	}
	if !slices.Contains(agent.Environments, environment) {
		return false
	}
	var env models.Environment
	if err := db.Where("name = ?", environment).First(&env).Error; err != nil {
		return false
	}
	if env.TargetGroup != "" && agent.Group != env.TargetGroup {
		return false
	}
	return true
}

// ListJobExecutions returns a job's executions (one per agent that started
// it, for its current attempt). The scheduler's job-status loop uses them to
// derive the job's overall status from the per-agent outcomes (fan-out).
func (s *Server) ListJobExecutions(ctx context.Context, req *dbpb.ListJobExecutionsRequest) (*dbpb.ListJobExecutionsResponse, error) {
	if req.GetJobId() == 0 {
		return nil, status.Error(codes.InvalidArgument, "job_id is required")
	}
	var job models.Job
	if err := s.db.WithContext(ctx).First(&job, req.GetJobId()).Error; err != nil {
		return nil, grpcErr(err)
	}
	var executions []models.JobExecution
	err := s.db.WithContext(ctx).
		Where("job_id = ? AND attempt = ?", req.GetJobId(), job.Attempt).
		Order("id").
		Find(&executions).Error
	if err != nil {
		return nil, grpcErr(err)
	}
	// Hydrate the executions' labels (F-29) from the Label table.
	s.hydrateExecutionLabels(ctx, executions)
	response := &dbpb.ListJobExecutionsResponse{}
	for i := range executions {
		response.Executions = append(response.Executions, toProtoJobExecution(&executions[i]))
	}
	return response, nil
}

// UpdateJobExecution records an agent's outcome for its execution of a job
// (fan-out): it sets the execution's status (and finished timestamp, step
// results, and outputs) for the agent's execution of the job's current
// attempt. The job row's overall status is not touched here — it is derived
// from the executions by the scheduler's job-status loop. A late report for an
// execution that already reached a terminal status is a no-op (the conditional
// update only applies while the execution is running), so an agent that
// finished just as its job was cancelled cannot clobber the terminal status.
func (s *Server) UpdateJobExecution(ctx context.Context, req *dbpb.UpdateJobExecutionRequest) (*dbpb.JobExecution, error) {
	if req.GetJobId() == 0 {
		return nil, status.Error(codes.InvalidArgument, "job_id is required")
	}
	if req.GetAgentName() == "" {
		return nil, status.Error(codes.InvalidArgument, "agent_name is required")
	}
	if req.GetStatus() == dbpb.JobStatus_JOB_STATUS_UNSPECIFIED {
		return nil, status.Error(codes.InvalidArgument, "status is required")
	}
	db := s.db.WithContext(ctx)
	var job models.Job
	if err := db.First(&job, req.GetJobId()).Error; err != nil {
		return nil, grpcErr(err)
	}
	modelStatus, err := jobStatusFromProto(req.GetStatus())
	if err != nil {
		return nil, status.Error(codes.InvalidArgument, err.Error())
	}
	updates := map[string]any{
		"status":     modelStatus,
		"updated_at": time.Now().UTC(),
	}
	if timestamp := req.GetFinishedAt(); timestamp != nil {
		instant := timestamp.AsTime()
		updates["finished_at"] = &instant
	}
	// The conditional update applies only while the execution is running, so a
	// late report for an execution that already reached a terminal status is a
	// no-op (mirroring the job-level terminal-status guard, F-05).
	result := db.Model(&models.JobExecution{}).
		Where("job_id = ? AND agent_name = ? AND attempt = ? AND status = ?",
			req.GetJobId(), req.GetAgentName(), job.Attempt, models.JobStatusRunning).
		Updates(updates)
	if result.Error != nil {
		return nil, grpcErr(result.Error)
	}
	// step_results and outputs (F-06) are informational per-step outcomes, not
	// part of the terminal-status guard: they are persisted whenever the agent
	// reports them (even on the execution's final report). Like the job-level
	// equivalents, they use an explicit Select so the JSON serializer runs.
	if results := req.GetStepResults(); len(results) > 0 {
		if err := db.Model(&models.JobExecution{}).
			Where("job_id = ? AND agent_name = ? AND attempt = ?", req.GetJobId(), req.GetAgentName(), job.Attempt).
			Select("StepResults").
			Updates(&models.JobExecution{StepResults: stepResultsFromProto(results)}).Error; err != nil {
			return nil, grpcErr(err)
		}
	}
	if outputs := req.GetOutputs(); len(outputs) > 0 {
		if err := db.Model(&models.JobExecution{}).
			Where("job_id = ? AND agent_name = ? AND attempt = ?", req.GetJobId(), req.GetAgentName(), job.Attempt).
			Select("Outputs").
			Updates(&models.JobExecution{Outputs: outputs}).Error; err != nil {
			return nil, grpcErr(err)
		}
	}
	var execution models.JobExecution
	if err := db.Where("job_id = ? AND agent_name = ? AND attempt = ?", req.GetJobId(), req.GetAgentName(), job.Attempt).
		First(&execution).Error; err != nil {
		return nil, grpcErr(err)
	}
	return toProtoJobExecution(&execution), nil
}

// AbandonAgentExecutions marks all of an agent's running executions as failed
// (fan-out). It is called when an agent re-registers after a restart: the
// agent's in-progress executions from before the restart are abandoned (the
// agent will not resume them) so they do not block the job's overall status.
// The job row's overall status is re-derived by the scheduler's job-status
// loop.
func (s *Server) AbandonAgentExecutions(ctx context.Context, req *dbpb.AbandonAgentExecutionsRequest) (*emptypb.Empty, error) {
	if req.GetAgentName() == "" {
		return nil, status.Error(codes.InvalidArgument, "agent_name is required")
	}
	now := time.Now().UTC()
	result := s.db.WithContext(ctx).
		Model(&models.JobExecution{}).
		Where("agent_name = ? AND status = ?", req.GetAgentName(), models.JobStatusRunning).
		Updates(map[string]any{
			"status":      models.JobStatusFailed,
			"finished_at": &now,
			"updated_at":  now,
		})
	if result.Error != nil {
		return nil, grpcErr(result.Error)
	}
	return &emptypb.Empty{}, nil
}

// DiscoverAgentExecutions lists an agent's executions that are STILL RUNNING
// (F-30.4 slice 3, item B): the fresh agent instance calls this at boot to
// discover the jobs its PREDECESSOR (same name) started and never finished,
// so it can adopt observation duty for each (reserve the ledger coordinate,
// await the worker's reconnect or the terminal report). Terminal executions
// are excluded — they need no observation.
func (s *Server) DiscoverAgentExecutions(ctx context.Context, req *dbpb.DiscoverAgentExecutionsRequest) (*dbpb.DiscoverAgentExecutionsResponse, error) {
	if req.GetAgentName() == "" {
		return nil, status.Error(codes.InvalidArgument, "agent_name is required")
	}
	var execs []*models.JobExecution
	if err := s.db.WithContext(ctx).
		Where("agent_name = ? AND status = ?", req.GetAgentName(), models.JobStatusRunning).
		Order("job_id ASC, attempt DESC").
		Find(&execs).Error; err != nil {
		return nil, grpcErr(err)
	}
	resp := &dbpb.DiscoverAgentExecutionsResponse{Executions: make([]*dbpb.JobExecution, 0, len(execs))}
	for _, ex := range execs {
		resp.Executions = append(resp.Executions, toProtoJobExecution(ex))
	}
	return resp, nil
}

// FailOrphanExecution marks ONE execution failed (F-30.4 slice 3): the
// agent's ReportChildDeath (abrupt child death) and the adoption sweep
// (an execution the fresh instance chose NOT to adopt) funnel through it.
// F-05 immunity is honored: the UPDATE is conditioned on status = running,
// so an execution that ALREADY reached a terminal status (the worker beat
// the death report) is left as-is. Mirrors the job-row derivation of
// ReportJobStatus: a single-target job flips its row to failed NOW (fast
// failure — no watchdog ride-out); a fan-out job leaves the row for the
// scheduler's job-status loop to derive from the executions.
func (s *Server) FailOrphanExecution(ctx context.Context, req *dbpb.FailOrphanExecutionRequest) (*dbpb.FailOrphanExecutionResponse, error) {
	if req.GetJobId() == 0 {
		return nil, status.Error(codes.InvalidArgument, "job_id is required")
	}
	if req.GetAgentName() == "" {
		return nil, status.Error(codes.InvalidArgument, "agent_name is required")
	}
	db := s.db.WithContext(ctx)
	var job models.Job
	if err := db.First(&job, req.GetJobId()).Error; err != nil {
		return nil, grpcErr(err)
	}
	now := time.Now().UTC()
	res := db.Model(&models.JobExecution{}).
		Where("job_id = ? AND agent_name = ? AND attempt = ? AND status = ?",
			req.GetJobId(), req.GetAgentName(), job.Attempt, models.JobStatusRunning).
		Updates(map[string]any{
			"status":      models.JobStatusFailed,
			"finished_at": &now,
			"updated_at":  now,
		})
	if res.Error != nil {
		return nil, grpcErr(res.Error)
	}
	failed := res.RowsAffected > 0
	if !failed {
		// Already terminal (immunity) or no such execution (the agent never
		// serviced this job — the API's oracle validation catches the latter
		// FIRST; this is the belt).
		return &dbpb.FailOrphanExecutionResponse{Failed: false}, nil
	}
	// Mirror ReportJobStatus's job-row maintenance: a job that does NOT fan
	// out to a group has no derivation loop covering it — flip its row now
	// (conditional on running, so a simultaneous terminal report loses
	// gracefully).
	if job.TargetGroup == "" {
		if err := db.Model(&models.Job{}).
			Where("id = ? AND status = ?", req.GetJobId(), models.JobStatusRunning).
			Updates(map[string]any{
				"status":      models.JobStatusFailed,
				"finished_at": &now,
				"updated_at":  now,
			}).Error; err != nil {
			return nil, grpcErr(err)
		}
	}
	return &dbpb.FailOrphanExecutionResponse{Failed: true}, nil
}

// ParkExecution checkpoints an execution that is PARKING at an approval gate
// (F-13.1): the worker reported awaiting_approval, the grace window elapsed
// without a decision, and the worker is about to voluntarily detach. The call
// records the checkpoint (gate step + the step-results snapshot + the banked
// elapsed-active-time), flips the execution to PARKED, and flips the job to
// PARKED. Conditional on the execution still being RUNNING (F-05 immunity: a
// worker that beat the park with a terminal report is left as-is), so a late
// park is a no-op.
func (s *Server) ParkExecution(ctx context.Context, req *dbpb.ParkExecutionRequest) (*dbpb.ParkExecutionResponse, error) {
	if req.GetJobId() == 0 {
		return nil, status.Error(codes.InvalidArgument, "job_id is required")
	}
	if req.GetAgentName() == "" {
		return nil, status.Error(codes.InvalidArgument, "agent_name is required")
	}
	if req.GetGateStep() == "" {
		return nil, status.Error(codes.InvalidArgument, "gate_step is required")
	}
	db := s.db.WithContext(ctx)
	var job models.Job
	if err := db.First(&job, req.GetJobId()).Error; err != nil {
		return nil, grpcErr(err)
	}
	// The CLOCK REFERENCE is the CALLING execution's own start (fan-out: each
	// agent's execution accrues its own active time; the job row's started_at
	// reflects whoever started first, which is not necessarily this agent).
	// NO execution at all is the "no running execution matched" case the proto
	// documents (parked=false), not an error.
	var execution models.JobExecution
	err := db.Where("job_id = ? AND agent_name = ? AND attempt = ?",
		req.GetJobId(), req.GetAgentName(), job.Attempt).
		Order("id DESC").First(&execution).Error
	if err != nil {
		if errors.Is(err, gorm.ErrRecordNotFound) {
			return &dbpb.ParkExecutionResponse{Parked: false}, nil
		}
		return nil, grpcErr(err)
	}
	// DECISION RECHECK (race-proofing): the worker polled the gate moments ago
	// and saw no decision, but a decision may have landed SINCE (the approve
	// endpoint resolved the gate while the worker was winding down). Recheck
	// the job's decision INSIDE the park transaction: a decided gate is NOT
	// parked — the resume machinery (or the rejection's finalization) owns the
	// job from here, and parking would fight it.
	if job.ApprovalDecision != "" {
		return &dbpb.ParkExecutionResponse{Parked: false}, nil
	}
	// ELAPSED COMPUTATION (clock freeze, F-13.1): the accrued ACTIVE time is
	// banked HERE (server-authoritative — the worker's own clock is not
	// trusted): the wall time since THIS execution started, MINUS the time
	// already banked in earlier park cycles of this attempt (ParkedTotal).
	// The resume worker's deadline computations subtract the banked figures
	// from the elapsed-active time, so a gate opened Friday and approved
	// Monday does not insta-timeout on resume.
	elapsed := time.Duration(0)
	if execution.StartedAt != nil {
		elapsed = time.Since(*execution.StartedAt)
	}
	if elapsed -= execution.ParkedTotal; elapsed < 0 {
		elapsed = 0
	}
	checkpoint := &models.ParkCheckpoint{
		GateStep:          req.GetGateStep(),
		StepResults:       stepResultsFromProto(req.GetStepResults()),
		ElapsedBeforePark: elapsed,
	}
	// Serialize the checkpoint HERE: a map-based Updates bypasses GORM's
	// field serializer (the serializer only fires for typed-model updates),
	// so passing the struct raw would hit the driver as an unsupported type.
	checkpointJSON, err := json.Marshal(checkpoint)
	if err != nil {
		return nil, grpcErr(fmt.Errorf("serialize park checkpoint: %w", err))
	}
	now := time.Now().UTC()
	// The park is TRANSACTIONAL with the decision recheck: the execution's
	// flip and the job's flip commit together, and the decision is re-read
	// under the transaction's snapshot so a decision landing between the read
	// above and the write cannot sneak past (the recheck inside the txn is
	// authoritative).
	var parked bool
	err = db.Transaction(func(tx *gorm.DB) error {
		var fresh models.Job
		if err := tx.First(&fresh, req.GetJobId()).Error; err != nil {
			return grpcErr(err)
		}
		if fresh.ApprovalDecision != "" {
			// A decision landed after the pre-check: do NOT park.
			return nil
		}
		res := tx.Model(&models.JobExecution{}).
			Where("job_id = ? AND agent_name = ? AND attempt = ? AND status = ?",
				req.GetJobId(), req.GetAgentName(), job.Attempt, models.JobStatusRunning).
			Updates(map[string]any{
				"status":          models.JobStatusParked,
				"parked_at":       &now,
				"park_checkpoint": string(checkpointJSON),
				"updated_at":      now,
			})
		if res.Error != nil {
			return grpcErr(res.Error)
		}
		if res.RowsAffected == 0 {
			// Already terminal (immunity) or no such execution: a late park is
			// a no-op (the API's oracle validation catches impostors FIRST;
			// this is the belt).
			return nil
		}
		parked = true
		// Flip the job row (conditional on running/awaiting_approval — the
		// worker reported the gate before parking, so the job is in one of the
		// two; a simultaneous terminal report loses gracefully).
		if err := tx.Model(&models.Job{}).
			Where("id = ? AND status IN ?", req.GetJobId(),
				[]models.JobStatus{models.JobStatusRunning, models.JobStatusAwaitingApproval}).
			Updates(map[string]any{
				"status":     models.JobStatusParked,
				"updated_at": now,
			}).Error; err != nil {
			return grpcErr(err)
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	if !parked {
		return &dbpb.ParkExecutionResponse{Parked: false}, nil
	}
	return &dbpb.ParkExecutionResponse{Parked: true}, nil
}

// ResumeExecution wakes a PARKED execution (F-13.1): the gate was approved
// and a resume worker is about to be spawned. It clears the park (the
// checkpoint stays on the execution as history), flips the execution back to
// RUNNING, and flips the job back to RUNNING. Conditional on the execution
// still being PARKED (a late resume for an already-resolved execution is a
// no-op).
func (s *Server) ResumeExecution(ctx context.Context, req *dbpb.ResumeExecutionRequest) (*dbpb.ResumeExecutionResponse, error) {
	if req.GetJobId() == 0 {
		return nil, status.Error(codes.InvalidArgument, "job_id is required")
	}
	if req.GetAgentName() == "" {
		return nil, status.Error(codes.InvalidArgument, "agent_name is required")
	}
	db := s.db.WithContext(ctx)
	var job models.Job
	if err := db.First(&job, req.GetJobId()).Error; err != nil {
		return nil, grpcErr(err)
	}
	// BANK THE PARK DURATION (clock freeze, F-13.1) TRANSACTIONALLY: the time
	// this execution spent parked (now − parked_at) joins its ParkedTotal —
	// the figure the NEXT park's elapsed computation subtracts, so successive
	// park/resume cycles each freeze their own wait. The read-modify-write
	// runs under the transaction's snapshot with the PARKED predicate on the
	// UPDATE itself, so a concurrent resume cannot double-count the gap.
	// Scalar arithmetic: a map-based update carries it fine (no serializer).
	now := time.Now().UTC()
	var parkedTotal time.Duration
	var resumed bool
	err := db.Transaction(func(tx *gorm.DB) error {
		var parked models.JobExecution
		if err := tx.Where("job_id = ? AND agent_name = ? AND attempt = ?",
			req.GetJobId(), req.GetAgentName(), job.Attempt).
			Order("id DESC").First(&parked).Error; err != nil {
			if errors.Is(err, gorm.ErrRecordNotFound) {
				// No execution at all: the "not parked" case the proto documents
				// (resumed=false), not an error.
				return nil
			}
			return grpcErr(err)
		}
		parkedTotal = parked.ParkedTotal
		if parked.ParkedAt != nil {
			if d := now.Sub(*parked.ParkedAt); d > 0 {
				parkedTotal += d
			}
		}
		res := tx.Model(&models.JobExecution{}).
			Where("job_id = ? AND agent_name = ? AND attempt = ? AND status = ?",
				req.GetJobId(), req.GetAgentName(), job.Attempt, models.JobStatusParked).
			Updates(map[string]any{
				"status":       models.JobStatusRunning,
				"parked_total": parkedTotal,
				"updated_at":   now,
			})
		if res.Error != nil {
			return grpcErr(res.Error)
		}
		resumed = res.RowsAffected > 0
		return nil
	})
	if err != nil {
		return nil, err
	}
	if !resumed {
		// Not parked (already resolved, or never parked): a late resume is a
		// no-op.
		return &dbpb.ResumeExecutionResponse{Resumed: false}, nil
	}
	// Flip the job row back (conditional on parked — a simultaneous terminal
	// report loses gracefully).
	if err := db.Model(&models.Job{}).
		Where("id = ? AND status = ?", req.GetJobId(), models.JobStatusParked).
		Updates(map[string]any{
			"status":     models.JobStatusRunning,
			"updated_at": now,
		}).Error; err != nil {
		return nil, grpcErr(err)
	}
	return &dbpb.ResumeExecutionResponse{Resumed: true}, nil
}

// ReportStepCompletion records that an agent completed a step of a job (the
// cross-agent step barrier). It upserts a StepCompletion row for the job's
// current attempt: an agent that reports the same step twice (e.g. after a
// retry of the same attempt) updates the existing row rather than inserting a
// duplicate. The row is keyed by (job, agent, step, attempt).
func (s *Server) ReportStepCompletion(ctx context.Context, req *dbpb.ReportStepCompletionRequest) (*emptypb.Empty, error) {
	if req.GetJobId() == 0 {
		return nil, status.Error(codes.InvalidArgument, "job_id is required")
	}
	if req.GetAgentName() == "" {
		return nil, status.Error(codes.InvalidArgument, "agent_name is required")
	}
	db := s.db.WithContext(ctx)
	var job models.Job
	if err := db.First(&job, req.GetJobId()).Error; err != nil {
		return nil, grpcErr(err)
	}
	completion := &models.StepCompletion{
		JobID:     uint(req.GetJobId()),
		AgentName: req.GetAgentName(),
		StepName:  req.GetStepName(),
		Attempt:   job.Attempt,
	}
	// Upsert on the composite key: insert the row if it is absent, otherwise
	// refresh its timestamp (the completion is idempotent).
	if err := db.Clauses(clause.OnConflict{
		Columns: []clause.Column{
			{Name: "job_id"}, {Name: "agent_name"}, {Name: "step_name"}, {Name: "attempt"},
		},
		DoUpdates: clause.AssignmentColumns([]string{"updated_at"}),
	}).Create(completion).Error; err != nil {
		return nil, grpcErr(err)
	}
	return &emptypb.Empty{}, nil
}

// CheckStepBarrier reports whether the barrier for a job's step is satisfied
// (every agent alive at the step's start has completed it) or whether the job
// has been cancelled. An agent that is not alive (it has not heartbeated
// within the liveness window) is dropped from the barrier, so an agent that
// dies mid-step cannot wedge the job. The barrier is satisfied when every
// alive agent in the job's group has a StepCompletion row for the job's
// current attempt and the step in question.
func (s *Server) CheckStepBarrier(ctx context.Context, req *dbpb.CheckStepBarrierRequest) (*dbpb.CheckStepBarrierResponse, error) {
	if req.GetJobId() == 0 {
		return nil, status.Error(codes.InvalidArgument, "job_id is required")
	}
	db := s.db.WithContext(ctx)
	var job models.Job
	if err := db.First(&job, req.GetJobId()).Error; err != nil {
		return nil, grpcErr(err)
	}
	// A cancelled job releases the barrier: a waiting agent should stop and
	// report the job cancelled.
	if job.Status == models.JobStatusCancelled {
		return &dbpb.CheckStepBarrierResponse{Cancelled: true}, nil
	}
	// The barrier only applies to a job that fans out to an agent group; a job
	// on a single target (an ephemeral worker) has no barrier to wait on.
	if job.TargetGroup == "" {
		return &dbpb.CheckStepBarrierResponse{Satisfied: true}, nil
	}
	var agents []models.Agent
	if err := db.Where("agent_group = ?", job.TargetGroup).Find(&agents).Error; err != nil {
		return nil, grpcErr(err)
	}
	// An agent is alive when its last_seen_at is within the liveness window.
	now := time.Now().UTC()
	alive := make([]string, 0, len(agents))
	for i := range agents {
		lastSeen := agents[i].LastSeenAt
		if lastSeen == nil {
			continue
		}
		if now.Sub(*lastSeen) <= agentAliveThreshold {
			alive = append(alive, agents[i].Name)
		}
	}
	if len(alive) == 0 {
		// No alive agent in the group (e.g. every agent is down). The
		// barrier is vacuously satisfied; the job-status loop and watchdog
		// handle the job's overall status.
		return &dbpb.CheckStepBarrierResponse{Satisfied: true}, nil
	}
	// Collect the set of agents that have completed this step for the job's
	// current attempt.
	var completions []models.StepCompletion
	if err := db.Where("job_id = ? AND step_name = ? AND attempt = ?",
		job.ID, req.GetStepName(), job.Attempt).Find(&completions).Error; err != nil {
		return nil, grpcErr(err)
	}
	completed := make(map[string]bool, len(completions))
	for i := range completions {
		completed[completions[i].AgentName] = true
	}
	// The barrier is satisfied when every alive agent has completed the step.
	for _, name := range alive {
		if !completed[name] {
			return &dbpb.CheckStepBarrierResponse{Satisfied: false}, nil
		}
	}
	return &dbpb.CheckStepBarrierResponse{Satisfied: true}, nil
}

// errJobNotClaimed signals that a conditional claim/update raced and lost:
// the job's state (or attempt counter) changed between the read and the
// guarded update, so RowsAffected was zero. Transactional callers roll the
// accompanying work back on this sentinel.
var errJobNotClaimed = errors.New("job not claimed")

// ClaimJobRetry atomically claims the next retry attempt for a job (F-04):
// it increments the job's attempt counter and resets it to pending (clearing
// the finished timestamp) only if the job is in a retryable state (pending,
// running, failed, or timed_out) and has not exhausted its retry budget. The
// conditional update is done atomically with a WHERE clause on the status and
// the attempt counter, so a job that reported a terminal status (succeeded or
// cancelled) between the check and the claim is left untouched, and a job
// that has used up its retries is never re-dispatched. It returns the claimed
// attempt number (1-based) and whether the claim succeeded.
func (s *Server) ClaimJobRetry(ctx context.Context, req *dbpb.ClaimJobRetryRequest) (*dbpb.ClaimJobRetryResponse, error) {
	if req.GetId() == 0 {
		return nil, status.Error(codes.InvalidArgument, "job id is required")
	}
	var job models.Job
	if err := s.db.WithContext(ctx).First(&job, req.GetId()).Error; err != nil {
		return nil, grpcErr(err)
	}
	// A job that succeeded or was cancelled is not retried.
	switch job.Status {
	case models.JobStatusSucceeded, models.JobStatusCancelled:
		return &dbpb.ClaimJobRetryResponse{Claimed: false, Attempt: int32(job.Attempt)}, nil
	}
	// A job with no retry policy (max_attempts 0) is never retried.
	if job.MaxAttempts == 0 {
		return &dbpb.ClaimJobRetryResponse{Claimed: false, Attempt: int32(job.Attempt)}, nil
	}
	// A job that has exhausted its retry budget is not retried. The budget is
	// the number of retries after the initial attempt, so the attempt counter
	// may reach at most 1 + max_attempts; once it has, no further attempt is
	// claimed.
	if job.Attempt >= job.MaxAttempts+1 {
		return &dbpb.ClaimJobRetryResponse{Claimed: false, Attempt: int32(job.Attempt)}, nil
	}
	// Archive + reset happen TOGETHER in one transaction (F-04 log history):
	// the outgoing attempt's log records are renamed "<name>#<gen>" and sealed
	// (frozen history), while the conditional reset below guards the claim.
	// Doing BOTH inside the tx means a losing racer rolls the archive back —
	// no phantom archives from duplicate claims. The generation is the
	// INCOMING attempt number (the natural ordinal for the attempt being
	// displaced).
	namespace := strconv.FormatUint(uint64(req.GetId()), 10)
	nextAttempt := job.Attempt + 1
	txAerr := s.db.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		if _, aerr := archiveJobLogs(tx, namespace, nextAttempt); aerr != nil {
			return aerr
		}
		// CLEAR THE OUTGOING ATTEMPT'S GATE STATE (F-13): same reasoning as
		// RerunJob — a retry is a fresh episode and must earn its own
		// approval decision; a lingering decision would auto-resolve the
		// retry's gate (and block its park recheck). ApprovalApprovers rides
		// a Select patch (JSON-serializer column — a raw map bypasses GORM's
		// serializer).
		clearPatch := &models.Job{
			Status:            models.JobStatusPending,
			Attempt:           nextAttempt,
			ApprovalDecision:  "",
			ApprovalActor:     "",
			ApprovalReason:    "",
			ApprovalMessage:   "",
			ApprovalApprovers: nil,
			ApprovalQuorum:    0,
			ApprovalStep:      "",
			UpdatedAt:         time.Now().UTC(),
		}
		result := tx.Model(&models.Job{}).
			Where("id = ? AND status IN ? AND attempt = ?", req.GetId(),
				[]models.JobStatus{models.JobStatusPending, models.JobStatusRunning, models.JobStatusFailed, models.JobStatusTimedOut}, job.Attempt).
			Select("Status", "Attempt", "FinishedAt",
				"ApprovalDecision", "ApprovalActor", "ApprovalReason",
				"ApprovalDecidedAt", "ApprovalMessage", "ApprovalApprovers",
				"ApprovalQuorum", "ApprovalStep", "ApprovalRequestedAt", "UpdatedAt").
			Updates(clearPatch)
		if result.Error != nil {
			return grpcErr(result.Error)
		}
		if result.RowsAffected == 0 {
			// The job changed state (or attempt) between the read and the
			// update; it was not claimed — roll the archive back.
			return errJobNotClaimed
		}
		return nil
	})
	if txAerr != nil {
		if errors.Is(txAerr, errJobNotClaimed) {
			// The job changed state (or attempt) between the read and the
			// update; it was not claimed.
			return &dbpb.ClaimJobRetryResponse{Claimed: false, Attempt: int32(job.Attempt)}, nil
		}
		return nil, txAerr
	}
	// The job was reset to pending for a retry (F-16): release its
	// concurrency slots so the retry re-acquires them. A job that is not
	// admitted is a no-op.
	if err := s.releaseJobSlots(ctx, uint(req.GetId())); err != nil {
		return nil, grpcErr(err)
	}
	return &dbpb.ClaimJobRetryResponse{Claimed: true, Attempt: int32(nextAttempt)}, nil
}

// RerunJob resets a finished job to pending with a fresh attempt (F-04): it
// sets the status to pending, the attempt to 1, and clears the finished
// timestamp. Only jobs in a terminal state (succeeded, failed, cancelled,
// timed_out, or skipped) can be re-run; a job that is still pending or
// running is rejected. The conditional update is atomic, so a job that is
// re-run concurrently is not clobbered.
func (s *Server) RerunJob(ctx context.Context, req *dbpb.RerunJobRequest) (*dbpb.Job, error) {
	if req.GetId() == 0 {
		return nil, status.Error(codes.InvalidArgument, "job id is required")
	}
	var job models.Job
	if err := s.db.WithContext(ctx).First(&job, req.GetId()).Error; err != nil {
		return nil, grpcErr(err)
	}
	// A disabled pipeline starts no new runs — a rerun is a new attempt.
	// A job with no pipeline (a standalone job) has no disabled gate.
	if job.PipelineID != nil {
		var jobPipeline models.Pipeline
		if err := s.db.WithContext(ctx).First(&jobPipeline, *job.PipelineID).Error; err != nil {
			return nil, grpcErr(err)
		}
		if jobPipeline.Disabled {
			return nil, errPipelineDisabled(*job.PipelineID)
		}
	}
	// Only a job in a terminal state can be re-run.
	switch job.Status {
	case models.JobStatusPending, models.JobStatusRunning:
		return nil, status.Errorf(codes.FailedPrecondition, "job %d is %s and cannot be re-run", req.GetId(), job.Status)
	}
	// Archive + reset happen TOGETHER in one transaction (F-04 log history):
	// the outgoing attempt's log records are renamed "<name>#<gen>" and sealed
	// (frozen history), while the conditional reset below guards the re-run.
	// Doing BOTH inside the tx means a losing racer rolls the archive back —
	// no phantom archives from duplicate re-runs. The generation is the job's
	// CURRENT attempt number (the ordinal of the attempt being displaced — a
	// manual re-run resets the counter to 1, so the attempt counter cannot
	// serve as the generator here).
	namespace := strconv.FormatUint(uint64(req.GetId()), 10)
	txErr := s.db.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		if _, aerr := archiveJobLogs(tx, namespace, job.Attempt); aerr != nil {
			return aerr
		}
		// ARBITRATE THE EPISODE (fan-out): the job's attempt counter RESETS
		// to 1, so the re-run reuses the SAME (job, agent, attempt)
		// coordinates as the episode it displaces. The duplicate-episode
		// guard in StartJobExecution counts executions at that coordinate
		// and declines while the job is not pending — so ANY leftover
		// execution row (INCLUDING a terminal one: the displaced episode's
		// finished executions) would decline the re-run's start for that
		// agent FOREVER once the first agent's start flips the job to
		// running (the witness: a fan-out job re-run — the second agent's
		// start was declined as a "duplicate", its logs never regenerated,
		// and the UI's Attempt picker stalled). HARD-DISPLACE every
		// execution row of the job: the re-run is the user's explicit
		// decision to displace the episode, and the job-status loop
		// re-derives the job from the FRESH executions alone. Hard-delete
		// (not a status flip) because the guard counts rows, not statuses.
		// UNSCOPED is LOAD-BEARING: JobExecution embeds gorm.Model (soft
		// delete), so a scoped Delete would only SET deleted_at — and the
		// active-coordinate unique index (uk_job_execution_active_coordinate,
		// F-30.4 slice 3) filters on STATUS, not liveness: a soft-deleted
		// RUNNING row still occupies its coordinate, and every fresh start
		// would be declined by the index forever (the witness: a re-run of
		// a job whose first episode left running rows — the re-run sat
		// pending while agents' polls were declined "coordinate held by a
		// racer" once per second).
		if err := tx.Unscoped().Where("job_id = ?", req.GetId()).Delete(&models.JobExecution{}).Error; err != nil {
			return grpcErr(err)
		}
		// CLEAR THE PREVIOUS EPISODE'S GATE STATE (F-13): the displacement
		// wipes the execution rows, but the JOB row still carries the
		// outgoing attempt's approval fingerprint (decision/actor/reason/
		// timestamps/message/quorum/step/approvers/requested-at). Leaving it
		// behind makes the re-run AUTO-RESOLVE its gate: CheckApproval
		// answers Resolved from the stale decision (the witness: a re-run of
		// a gated job sailed THROUGH the gate without anyone deciding — the
		// approval handler's first poll saw the old "approved" and continued;
		// worse, a lingering decision also blocks ParkExecution's recheck,
		// so a mid-job gate could never park). The fresh attempt must earn
		// its own decision. ApprovalApprovers is a JSON-serializer column, so
		// it rides a Select patch (a raw map would bypass GORM's serializer —
		// the same lesson as ParkExecution's checkpoint).
		clearPatch := &models.Job{
			Status:            models.JobStatusPending,
			Attempt:           1,
			ApprovalDecision:  "",
			ApprovalActor:     "",
			ApprovalReason:    "",
			ApprovalMessage:   "",
			ApprovalApprovers: nil,
			ApprovalQuorum:    0,
			ApprovalStep:      "",
			UpdatedAt:         time.Now().UTC(),
		}
		result := tx.Model(&models.Job{}).
			Where("id = ? AND status IN ?", req.GetId(),
				[]models.JobStatus{models.JobStatusSucceeded, models.JobStatusFailed, models.JobStatusCancelled, models.JobStatusTimedOut, models.JobStatusSkipped}).
			Select("Status", "Attempt", "FinishedAt",
				"ApprovalDecision", "ApprovalActor", "ApprovalReason",
				"ApprovalDecidedAt", "ApprovalMessage", "ApprovalApprovers",
				"ApprovalQuorum", "ApprovalStep", "ApprovalRequestedAt", "UpdatedAt").
			Updates(clearPatch)
		if result.Error != nil {
			return grpcErr(result.Error)
		}
		if result.RowsAffected == 0 {
			// The job changed state between the read and the update; it was
			// not re-run — roll the archive back.
			return errJobNotClaimed
		}
		return nil
	})
	if txErr != nil {
		if errors.Is(txErr, errJobNotClaimed) {
			return nil, status.Errorf(codes.FailedPrecondition, "job %d is no longer in a terminal state", req.GetId())
		}
		return nil, txErr
	}
	// The job was reset to pending (F-16): release its concurrency slots so
	// the re-run re-acquires them. A job that is not admitted is a no-op.
	if err := s.releaseJobSlots(ctx, uint(req.GetId())); err != nil {
		return nil, grpcErr(err)
	}
	updated, err := s.GetJob(ctx, &dbpb.GetJobRequest{Id: req.GetId()})
	if err != nil {
		return nil, err
	}
	return updated, nil
}

func (s *Server) DeleteJob(ctx context.Context, req *dbpb.DeleteJobRequest) (*emptypb.Empty, error) {
	result := s.db.WithContext(ctx).Delete(&models.Job{}, req.GetId())
	if result.Error != nil {
		return nil, grpcErr(result.Error)
	}
	if result.RowsAffected == 0 {
		return nil, status.Error(codes.NotFound, "job not found")
	}
	return &emptypb.Empty{}, nil
}

// ---------------------------------------------------------------------------
// Agents
// ---------------------------------------------------------------------------

// RegisterAgent upserts an agent by name: an unknown name creates the
// agent, a known name updates its group and address.
func (s *Server) RegisterAgent(ctx context.Context, req *dbpb.RegisterAgentRequest) (*dbpb.Agent, error) {
	if req.GetName() == "" {
		return nil, status.Error(codes.InvalidArgument, "agent name is required")
	}
	agent := &models.Agent{}
	if err := s.db.WithContext(ctx).Where("name = ?", req.GetName()).FirstOrCreate(agent, models.Agent{Name: req.GetName()}).Error; err != nil {
		return nil, grpcErr(err)
	}
	agent.Group = req.GetGroup()
	agent.Address = req.GetAddress()
	// The agent's environment membership (F-17) is declared at registration
	// (configurable, multiple). Re-registration (e.g. after a restart) updates
	// it: the agent's declared environments replace its stored list.
	agent.Environments = req.GetEnvironments()
	now := time.Now().UTC()
	agent.LastSeenAt = &now
	if err := s.db.WithContext(ctx).Save(agent).Error; err != nil {
		return nil, grpcErr(err)
	}
	// The agent's labels (F-29) are declared at registration (configurable, like
	// its environments, F-17). Re-registration (e.g. after a restart) updates
	// them: the agent's declared labels replace its stored set in the Label table
	// (owner_type "agent").
	if err := replaceLabels(s.db.WithContext(ctx), models.LabelOwnerAgent, agent.ID, req.GetLabels()); err != nil {
		return nil, grpcErr(err)
	}
	agent.Labels = req.GetLabels()
	return toProtoAgent(agent), nil
}

func (s *Server) GetAgent(ctx context.Context, req *dbpb.GetAgentRequest) (*dbpb.Agent, error) {
	db := s.db.WithContext(ctx)
	var agent models.Agent
	if err := db.Where("name = ?", req.GetName()).First(&agent).Error; err != nil {
		return nil, grpcErr(err)
	}
	// Hydrate the agent's labels (F-29) from the Label table.
	agent.Labels = loadLabels(db, models.LabelOwnerAgent, agent.ID)
	return toProtoAgent(&agent), nil
}

func (s *Server) ListAgents(ctx context.Context, req *dbpb.ListAgentsRequest) (*dbpb.ListAgentsResponse, error) {
	query := s.db.WithContext(ctx).Model(&models.Agent{})
	if req.GetGroup() != "" {
		// agent_group: the column name (group is a reserved SQL keyword).
		query = query.Where("agent_group = ?", req.GetGroup())
	}
	var agents []models.Agent
	if err := query.Order("id").Find(&agents).Error; err != nil {
		return nil, grpcErr(err)
	}
	// Hydrate the agents' labels (F-29) from the Label table.
	s.hydrateAgentLabels(ctx, agents)
	response := &dbpb.ListAgentsResponse{}
	for i := range agents {
		response.Agents = append(response.Agents, toProtoAgent(&agents[i]))
	}
	return response, nil
}

func (s *Server) HeartbeatAgent(ctx context.Context, req *dbpb.HeartbeatAgentRequest) (*dbpb.Agent, error) {
	now := time.Now().UTC()
	result := s.db.WithContext(ctx).Model(&models.Agent{}).Where("name = ?", req.GetName()).Update("last_seen_at", now)
	if result.Error != nil {
		return nil, grpcErr(result.Error)
	}
	if result.RowsAffected == 0 {
		return nil, status.Error(codes.NotFound, "agent not found")
	}
	db := s.db.WithContext(ctx)
	var agent models.Agent
	if err := db.Where("name = ?", req.GetName()).First(&agent).Error; err != nil {
		return nil, grpcErr(err)
	}
	// Hydrate the agent's labels (F-29) from the Label table.
	agent.Labels = loadLabels(db, models.LabelOwnerAgent, agent.ID)
	return toProtoAgent(&agent), nil
}

func (s *Server) DeleteAgent(ctx context.Context, req *dbpb.DeleteAgentRequest) (*emptypb.Empty, error) {
	result := s.db.WithContext(ctx).Where("name = ?", req.GetName()).Delete(&models.Agent{})
	if result.Error != nil {
		return nil, grpcErr(result.Error)
	}
	if result.RowsAffected == 0 {
		return nil, status.Error(codes.NotFound, "agent not found")
	}
	return &emptypb.Empty{}, nil
}

// ---------------------------------------------------------------------------
// Environments (F-17)
// ---------------------------------------------------------------------------

// CreateEnvironment adds an environment (F-17), or REVIVES one: the name
// is the identity, so creating a name that already exists — live or
// soft-deleted — updates that row in place (clearing the tombstone) instead
// of colliding on the unique index. A brand-new name joins the END of the
// display order (max + 1), so existing ranks never shift on create.
func (s *Server) CreateEnvironment(ctx context.Context, req *dbpb.CreateEnvironmentRequest) (*dbpb.Environment, error) {
	name := models.NormalizeEnvironmentName(req.GetName())
	if name == "" {
		return nil, status.Error(codes.InvalidArgument, "environment name is required")
	}
	db := s.db.WithContext(ctx)
	var env models.Environment
	err := db.Unscoped().Where("name = ?", name).First(&env).Error
	if err != nil && !errors.Is(err, gorm.ErrRecordNotFound) {
		return nil, grpcErr(err)
	}
	if errors.Is(err, gorm.ErrRecordNotFound) {
		var maxPosition int
		if err := db.Model(&models.Environment{}).Select("COALESCE(MAX(position), -1)").Scan(&maxPosition).Error; err != nil {
			return nil, grpcErr(err)
		}
		env = models.Environment{
			Name:             name,
			Description:      req.GetDescription(),
			TargetGroup:      req.GetTargetGroup(),
			RequiresApproval: req.GetRequiresApproval(),
			Automation:       automationFromProto(req.GetAutomation()),
			Position:         maxPosition + 1,
		}
		if err := db.Create(&env).Error; err != nil {
			return nil, grpcErr(err)
		}
	} else {
		// Revive / update in place: clear the tombstone and apply the new
		// fields, keeping the original display position (the row never
		// left the order — it was only hidden).
		updates := map[string]any{
			"description":       req.GetDescription(),
			"target_group":      req.GetTargetGroup(),
			"requires_approval": req.GetRequiresApproval(),
			"deleted_at":        nil,
		}
		if req.GetAutomation() != dbpb.Automation_AUTOMATION_UNSPECIFIED {
			updates["automation"] = automationFromProto(req.GetAutomation())
		}
		if err := db.Unscoped().Model(&env).Updates(updates).Error; err != nil {
			return nil, grpcErr(err)
		}
		env.Description = req.GetDescription()
		env.TargetGroup = req.GetTargetGroup()
		env.RequiresApproval = req.GetRequiresApproval()
		if req.GetAutomation() != dbpb.Automation_AUTOMATION_UNSPECIFIED {
			env.Automation = automationFromProto(req.GetAutomation())
		}
		env.DeletedAt = gorm.DeletedAt{}
	}
	// The environment's labels (F-29) are written to the Label table (owner_type
	// "environment"); the in-memory field is not a column.
	if err := replaceLabels(db, models.LabelOwnerEnvironment, env.ID, req.GetLabels()); err != nil {
		return nil, grpcErr(err)
	}
	env.Labels = req.GetLabels()
	return toProtoEnvironment(&env), nil
}

// GetEnvironment returns the named environment. A missing environment returns
// NotFound.
func (s *Server) GetEnvironment(ctx context.Context, req *dbpb.GetEnvironmentRequest) (*dbpb.Environment, error) {
	db := s.db.WithContext(ctx)
	var env models.Environment
	if err := db.Where("name = ?", models.NormalizeEnvironmentName(req.GetName())).First(&env).Error; err != nil {
		return nil, grpcErr(err)
	}
	// Hydrate the environment's labels (F-29) from the Label table.
	env.Labels = loadLabels(db, models.LabelOwnerEnvironment, env.ID)
	return toProtoEnvironment(&env), nil
}

// validateDefinitionEnvironments requires every environment a set of job
// definitions names to already exist (F-17): an environment is created
// first (Environments page / API), then pipelines may target it. Saving a
// typo'd name fails loudly instead of silently creating a bare row nobody
// meant. Empty names (raw target_group jobs) are exempt.
func validateDefinitionEnvironments(tx *gorm.DB, defs []models.JobDefinition) error {
	seen := make(map[string]bool, len(defs))
	wanted := make([]string, 0, len(defs))
	for _, def := range defs {
		if def.Environment != "" && !seen[def.Environment] {
			seen[def.Environment] = true
			wanted = append(wanted, models.NormalizeEnvironmentName(def.Environment))
		}
	}
	if len(wanted) == 0 {
		return nil
	}
	var existing []string
	if err := tx.Model(&models.Environment{}).Where("name IN ?", wanted).Pluck("name", &existing).Error; err != nil {
		return err
	}
	have := make(map[string]bool, len(existing))
	for _, name := range existing {
		have[name] = true
	}
	var missing []string
	for _, name := range wanted {
		if !have[name] {
			missing = append(missing, name)
		}
	}
	if len(missing) > 0 {
		sort.Strings(missing)
		return status.Errorf(codes.InvalidArgument,
			"unknown environment(s): %s — create the environment first", strings.Join(missing, ", "))
	}
	return nil
}

// ListEnvironments returns every environment, optionally filtered by name
// prefix, ordered by display position (ties broken by name).
func (s *Server) ListEnvironments(ctx context.Context, req *dbpb.ListEnvironmentsRequest) (*dbpb.ListEnvironmentsResponse, error) {
	query := s.db.WithContext(ctx).Model(&models.Environment{})
	if req.GetNamePrefix() != "" {
		query = query.Where("name LIKE ?", models.NormalizeEnvironmentName(req.GetNamePrefix())+"%")
	}
	var envs []models.Environment
	if err := query.Order("position ASC, name ASC").Find(&envs).Error; err != nil {
		return nil, grpcErr(err)
	}
	// Hydrate the environments' labels (F-29) from the Label table.
	s.hydrateEnvironmentLabels(ctx, envs)
	response := &dbpb.ListEnvironmentsResponse{}
	for i := range envs {
		response.Environments = append(response.Environments, toProtoEnvironment(&envs[i]))
	}
	return response, nil
}

// ReorderEnvironments assigns dense display positions (0, 1, 2, ...) to the
// named environments in the given order, in one transaction. Names that do
// not exist are ignored; environments not named keep their relative order
// after the named ones. Returns the full ordered list.
func (s *Server) ReorderEnvironments(ctx context.Context, req *dbpb.ReorderEnvironmentsRequest) (*dbpb.ListEnvironmentsResponse, error) {
	db := s.db.WithContext(ctx)
	var envs []models.Environment
	if err := db.Order("position ASC, name ASC").Find(&envs).Error; err != nil {
		return nil, grpcErr(err)
	}
	// Rank the named environments first (in the caller's order, skipping
	// unknowns and repeats), then the rest in their current order.
	ranked := make([]models.Environment, 0, len(envs))
	seen := make(map[string]bool, len(req.GetNames()))
	for _, rawName := range req.GetNames() {
		name := models.NormalizeEnvironmentName(rawName)
		if seen[name] {
			continue
		}
		seen[name] = true
		for i := range envs {
			if envs[i].Name == name {
				ranked = append(ranked, envs[i])
				break
			}
		}
	}
	for _, env := range envs {
		if !seen[env.Name] {
			ranked = append(ranked, env)
		}
	}
	if err := db.Transaction(func(tx *gorm.DB) error {
		for position, env := range ranked {
			if env.Position == position {
				continue
			}
			if err := tx.Model(&models.Environment{}).Where("id = ?", env.ID).Update("position", position).Error; err != nil {
				return err
			}
		}
		return nil
	}); err != nil {
		return nil, grpcErr(err)
	}
	// Return the refreshed, ordered list (positions now reflect the reorder).
	return s.ListEnvironments(ctx, &dbpb.ListEnvironmentsRequest{})
}

// UpdateEnvironment edits an environment's description, target group,
// approval policy, and automation policy. A missing environment returns
// NotFound.
func (s *Server) UpdateEnvironment(ctx context.Context, req *dbpb.UpdateEnvironmentRequest) (*dbpb.Environment, error) {
	if models.NormalizeEnvironmentName(req.GetName()) == "" {
		return nil, status.Error(codes.InvalidArgument, "environment name is required")
	}
	db := s.db.WithContext(ctx)
	var env models.Environment
	if err := db.Where("name = ?", models.NormalizeEnvironmentName(req.GetName())).First(&env).Error; err != nil {
		return nil, grpcErr(err)
	}
	updates := map[string]any{
		"description":       req.GetDescription(),
		"target_group":      req.GetTargetGroup(),
		"requires_approval": req.GetRequiresApproval(),
	}
	if req.GetAutomation() != dbpb.Automation_AUTOMATION_UNSPECIFIED {
		updates["automation"] = automationFromProto(req.GetAutomation())
	}
	if err := db.Model(&env).Updates(updates).Error; err != nil {
		return nil, grpcErr(err)
	}
	// When labels are supplied (F-29) they replace the environment's existing
	// labels in the Label table (owner_type "environment"); when none are supplied
	// the environment's labels are left unchanged.
	if req.GetLabels() != nil {
		if err := replaceLabels(db, models.LabelOwnerEnvironment, env.ID, req.GetLabels()); err != nil {
			return nil, grpcErr(err)
		}
		env.Labels = req.GetLabels()
	} else {
		env.Labels = loadLabels(db, models.LabelOwnerEnvironment, env.ID)
	}
	return toProtoEnvironment(&env), nil
}

// DeleteEnvironment soft-deletes an environment: it tombstones the row
// (gorm.Model's DeletedAt) and leaves its labels and display position
// intact. GORM's automatic `deleted_at IS NULL` filter then hides it from
// ListEnvironments / GetEnvironment / pipeline saves, so a deleted
// environment starts no new jobs — but CreateEnvironment with the same
// name revives it exactly as it was. Deleting an already-deleted (or
// missing) environment returns NotFound.
func (s *Server) DeleteEnvironment(ctx context.Context, req *dbpb.DeleteEnvironmentRequest) (*emptypb.Empty, error) {
	result := s.db.WithContext(ctx).Where("name = ?", models.NormalizeEnvironmentName(req.GetName())).Delete(&models.Environment{})
	if result.Error != nil {
		return nil, grpcErr(result.Error)
	}
	if result.RowsAffected == 0 {
		return nil, status.Error(codes.NotFound, "environment not found")
	}
	return &emptypb.Empty{}, nil
}

// RestoreEnvironment clears a soft-deleted environment's tombstone, making
// it visible again. Restoring a live (or missing) environment returns
// NotFound.
func (s *Server) RestoreEnvironment(ctx context.Context, req *dbpb.RestoreEnvironmentRequest) (*dbpb.Environment, error) {
	db := s.db.WithContext(ctx)
	var env models.Environment
	// Unscoped: the tombstoned row is invisible to a scoped query.
	if err := db.Unscoped().Where("name = ?", models.NormalizeEnvironmentName(req.GetName())).First(&env).Error; err != nil {
		return nil, grpcErr(err)
	}
	if env.DeletedAt.Time.IsZero() {
		return nil, status.Error(codes.NotFound, "environment not found")
	}
	if err := db.Unscoped().Model(&models.Environment{}).
		Where("id = ?", env.ID).
		Update("deleted_at", nil).Error; err != nil {
		return nil, grpcErr(err)
	}
	env.DeletedAt = gorm.DeletedAt{}
	env.Labels = loadLabels(db, models.LabelOwnerEnvironment, env.ID)
	return toProtoEnvironment(&env), nil
}

// GetDeletedEnvironment fetches a soft-deleted environment by name
// (Unscoped), so the UI can show its name on the post-delete page. NotFound
// when the environment is live or does not exist.
func (s *Server) GetDeletedEnvironment(ctx context.Context, req *dbpb.GetDeletedEnvironmentRequest) (*dbpb.Environment, error) {
	db := s.db.WithContext(ctx)
	var env models.Environment
	if err := db.Unscoped().Where("name = ?", models.NormalizeEnvironmentName(req.GetName())).First(&env).Error; err != nil {
		return nil, grpcErr(err)
	}
	if env.DeletedAt.Time.IsZero() {
		return nil, status.Error(codes.NotFound, "environment not found")
	}
	env.Labels = loadLabels(db, models.LabelOwnerEnvironment, env.ID)
	return toProtoEnvironment(&env), nil
}

// ListAgentsByEnvironment returns the agents that belong to the named
// environment (F-17): the agents whose declared environment list includes it.
// This is how the API resolves an environment to its target agents when it
// dispatches a job targeting the environment.
func (s *Server) ListAgentsByEnvironment(ctx context.Context, req *dbpb.ListAgentsByEnvironmentRequest) (*dbpb.ListAgentsResponse, error) {
	req = &dbpb.ListAgentsByEnvironmentRequest{Environment: models.NormalizeEnvironmentName(req.GetEnvironment())}
	if req.GetEnvironment() == "" {
		return nil, status.Error(codes.InvalidArgument, "environment is required")
	}
	var agents []models.Agent
	if err := s.db.WithContext(ctx).Order("id").Find(&agents).Error; err != nil {
		return nil, grpcErr(err)
	}
	// Hydrate the agents' labels (F-29) from the Label table.
	s.hydrateAgentLabels(ctx, agents)
	response := &dbpb.ListAgentsResponse{}
	for i := range agents {
		if agentInEnvironment(&agents[i], req.GetEnvironment()) {
			response.Agents = append(response.Agents, toProtoAgent(&agents[i]))
		}
	}
	return response, nil
}

// ProceedJob releases a job held by a `manual` environment (F-17): it
// conditionally marks the job as running (and stamps the started timestamp)
// only if the job is still awaiting_proceed. It returns whether the job was
// proceeded. A job that is no longer awaiting_proceed (it was cancelled, or it
// was already proceeded) is left untouched, so a late proceed is a no-op.
func (s *Server) ProceedJob(ctx context.Context, req *dbpb.ProceedJobRequest) (*dbpb.ProceedJobResponse, error) {
	if req.GetJobId() == 0 {
		return nil, status.Error(codes.InvalidArgument, "job_id is required")
	}
	now := time.Now().UTC()
	result := s.db.WithContext(ctx).
		Where("id = ? AND status = ?", req.GetJobId(), models.JobStatusAwaitingProceed).
		Updates(map[string]any{
			"status":     models.JobStatusRunning,
			"started_at": now,
		})
	if result.Error != nil {
		return nil, grpcErr(result.Error)
	}
	return &dbpb.ProceedJobResponse{Proceeded: result.RowsAffected > 0}, nil
}

// agentInEnvironment reports whether the agent belongs to the named
// environment (its declared environment list includes it).
func agentInEnvironment(agent *models.Agent, environment string) bool {
	for _, env := range agent.Environments {
		if env == environment {
			return true
		}
	}
	return false
}

// toProtoEnvironment converts a model Environment into its proto form.
func toProtoEnvironment(env *models.Environment) *dbpb.Environment {
	proto := &dbpb.Environment{
		Id:               int64(env.ID),
		Name:             env.Name,
		Description:      env.Description,
		TargetGroup:      env.TargetGroup,
		RequiresApproval: env.RequiresApproval,
		Automation:       automationToProto(env.Automation),
		CreatedAt:        timestamppb.New(env.CreatedAt),
		UpdatedAt:        timestamppb.New(env.UpdatedAt),
		Labels:           env.Labels,
		Position:         int32(env.Position),
	}
	return proto
}

// ---------------------------------------------------------------------------
// IdP signing keys
// ---------------------------------------------------------------------------

// ListIDPSigningKeys returns the IdP's signing keyring: the current key plus
// any not-yet-expired predecessor keys.
func (s *Server) ListIDPSigningKeys(ctx context.Context, _ *dbpb.ListIDPSigningKeysRequest) (*dbpb.ListIDPSigningKeysResponse, error) {
	var keys []models.IDPSigningKey
	if err := s.db.WithContext(ctx).Order("id").Find(&keys).Error; err != nil {
		return nil, grpcErr(err)
	}
	response := &dbpb.ListIDPSigningKeysResponse{}
	for i := range keys {
		response.Keys = append(response.Keys, toProtoIDPSigningKey(&keys[i]))
	}
	return response, nil
}

// SetIDPSigningKeys atomically replaces the IdP's signing keyring with the
// given keys. It runs in a single transaction (delete-all, UPSERT the new
// set) so concurrent IdP replicas never observe a torn keyring. The upsert
// (INSERT … ON CONFLICT(kid) UPDATE) makes the replace IDEMPOTENT: two
// replicas starting moments apart both normalize the same ring and both
// write it — the loser's conflicting INSERTs converge into UPDATEs instead
// of violating the UNIQUE(kid) index (without this, the losing replica
// crashed at startup: "constraint failed: id_p_signing_keys.kid").
func (s *Server) SetIDPSigningKeys(ctx context.Context, req *dbpb.SetIDPSigningKeysRequest) (*emptypb.Empty, error) {
	err := s.db.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		if err := tx.Where("1 = 1").Delete(&models.IDPSigningKey{}).Error; err != nil {
			return err
		}
		for _, key := range req.GetKeys() {
			mk, err := signingKeyFromProto(key)
			if err != nil {
				return err
			}
			if err := tx.Clauses(clause.OnConflict{
				Columns:   []clause.Column{{Name: "kid"}},
				UpdateAll: true,
			}).Create(mk).Error; err != nil {
				return err
			}
		}
		return nil
	})
	if err != nil {
		return nil, grpcErr(err)
	}
	return &emptypb.Empty{}, nil
}

// ---------------------------------------------------------------------------
// IdP authorization codes
// ---------------------------------------------------------------------------

// StoreIDPAuthCode stores a single-use OIDC authorization code.
func (s *Server) StoreIDPAuthCode(ctx context.Context, req *dbpb.StoreIDPAuthCodeRequest) (*emptypb.Empty, error) {
	code := req.GetCode()
	if code == nil || code.GetCode() == "" {
		return nil, status.Error(codes.InvalidArgument, "code is required")
	}
	ac := &models.IDPAuthCode{
		Code:          code.GetCode(),
		ClientID:      code.GetClientId(),
		RedirectURI:   code.GetRedirectUri(),
		CodeChallenge: code.GetCodeChallenge(),
		Subject:       code.GetSubject(),
		Name:          code.GetName(),
		Email:         code.GetEmail(),
		Roles:         code.GetRoles(),
	}
	if ts := code.GetCreatedAt(); ts != nil {
		ac.CreatedAt = ts.AsTime()
	}
	if err := s.db.WithContext(ctx).Create(ac).Error; err != nil {
		return nil, grpcErr(err)
	}
	return &emptypb.Empty{}, nil
}

// ConsumeIDPAuthCode atomically fetches and deletes an authorization code so
// a code can be redeemed by at most one replica. A missing code returns
// NotFound.
func (s *Server) ConsumeIDPAuthCode(ctx context.Context, req *dbpb.ConsumeIDPAuthCodeRequest) (*dbpb.IDPAuthCode, error) {
	if req.GetCode() == "" {
		return nil, status.Error(codes.InvalidArgument, "code is required")
	}
	var ac models.IDPAuthCode
	err := s.db.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		if err := tx.Clauses(clause.Locking{Strength: "UPDATE"}).
			Where("code = ?", req.GetCode()).First(&ac).Error; err != nil {
			return err
		}
		return tx.Delete(&ac).Error
	})
	if err != nil {
		return nil, grpcErr(err)
	}
	return toProtoIDPAuthCode(&ac), nil
}

// PruneIDPAuthCodes deletes authorization codes created before the given
// instant, or all of them when the instant is unset.
func (s *Server) PruneIDPAuthCodes(ctx context.Context, req *dbpb.PruneIDPAuthCodesRequest) (*emptypb.Empty, error) {
	query := s.db.WithContext(ctx).Model(&models.IDPAuthCode{})
	if ts := req.GetCreatedBefore(); ts != nil {
		// .UTC(): storage-zone bound (timestamp standard; see
		// ListAuditEvents' annotation). Security-relevant: a mixed-zone
		// bound can UNDER-prune, retaining expired auth codes past their
		// expiry.
		query = query.Where("created_at < ?", ts.AsTime().UTC())
	} else {
		query = query.Where("1 = 1")
	}
	if err := query.Delete(&models.IDPAuthCode{}).Error; err != nil {
		return nil, grpcErr(err)
	}
	return &emptypb.Empty{}, nil
}

// ---------------------------------------------------------------------------
// IdP users
// ---------------------------------------------------------------------------

// createUser registers (or updates) a user. Email is the unique key: when a
// user with the email already exists the profile and roles are updated (and
// the password hash replaced when a new one is supplied). A new user is given
// a stable string ID (the token's subject). The password is stored only as
// the supplied hash; the plaintext is never persisted by the database service.
//
// Lifecycle (F-28.3): a NEW user is born active and non-tombstoned; the
// tombstone and deactivation belong solely to the lifecycle RPCs
// (DeleteIDPUser / DeactivateIDPUser / ReactivateIDPUser), so registering
// can never resurrect a deprovisioned identity.
func (s *Server) createUser(ctx context.Context, u *dbpb.IDPUser, fresh bool) (*dbpb.IDPUser, error) {
	var existing models.IDPUser
	// Look up the LIVE row first: a tombstoned row of the same username is
	// a different person. Fresh (the admin create door) always inserts a
	// brand-new row; non-fresh callers (Register/JIT/SCIM) fall back to
	// the tombstone and upsert it, preserving the reservation semantics.
	err := s.db.WithContext(ctx).Where("lower(username) = ? AND deleted_at IS NULL", strings.ToLower(u.GetUsername())).First(&existing).Error
	if errors.Is(err, gorm.ErrRecordNotFound) && !fresh {
		err = s.db.WithContext(ctx).Where("lower(username) = ?", strings.ToLower(u.GetUsername())).First(&existing).Error
	}
	switch {
	case errors.Is(err, gorm.ErrRecordNotFound):
		// New user: the database assigns the ID (auto-increment primary key).
		user := &models.IDPUser{
			Username:                    u.GetUsername(),
			UsernameKey:                 strings.ToLower(strings.TrimSpace(u.GetUsername())),
			FirstName:                   u.GetFirstName(),
			LastName:                    u.GetLastName(),
			Email:                       u.GetEmail(),
			PasswordHash:                u.GetPasswordHash(),
			Active:                      true,
			ExternalID:                  u.GetExternalId(),
			Provisioned:                 u.GetProvisioned(),
			TemporaryPasswordHash:       u.GetTemporaryPasswordHash(),
			TemporaryPasswordValidUntil: tsOrNil(u.GetTemporaryPasswordValidUntil()),
			CreatedAt:                   time.Now().UTC(),
			UpdatedAt:                   time.Now().UTC(),
		}
		txErr := s.db.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
			if err := tx.Create(user).Error; err != nil {
				return err
			}
			return s.syncUserManualBindingsTx(tx, user.ID, u.GetRoles())
		})
		if txErr != nil {
			return nil, grpcErr(txErr)
		}
		return s.userProto(ctx, user)
	case err != nil:
		return nil, grpcErr(err)
	default:
		// Existing user: update the profile and roles; replace the password
		// hash only when a new one is supplied. CreatedAt is PRESERVED (the
		// row's original birth moment; F-28.4's SCIM meta echoes it).
		existing.UsernameKey = strings.ToLower(strings.TrimSpace(existing.Username))
		existing.FirstName = u.GetFirstName()
		existing.LastName = u.GetLastName()
		existing.Email = u.GetEmail()
		if u.GetPasswordHash() != "" {
			existing.PasswordHash = u.GetPasswordHash()
		}
		existing.UpdatedAt = time.Now().UTC()
		txErr := s.db.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
			if err := tx.Save(&existing).Error; err != nil {
				return err
			}
			return s.syncUserManualBindingsTx(tx, existing.ID, u.GetRoles())
		})
		if txErr != nil {
			return nil, grpcErr(txErr)
		}
		return s.userProto(ctx, &existing)
	}
}

// CreateUser registers (or updates) a user (see createUser).
func (s *Server) CreateUser(ctx context.Context, req *dbpb.CreateIDPUserRequest) (*dbpb.IDPUser, error) {
	u := req.GetUser()
	if u == nil || u.GetUsername() == "" {
		return nil, status.Error(codes.InvalidArgument, "username is required")
	}
	return s.createUser(ctx, u, req.GetFresh())
}

// getUser loads a user by AT MOST ONE of the mutually-exclusive locators id,
// username, or externalID (more than one set is InvalidArgument; none is
// InvalidArgument). When includeDeleted is false a tombstoned (deprovisioned)
// user is treated as NotFound (F-28.3). A missing user returns NotFound.
func (s *Server) getUser(ctx context.Context, id int64, username, externalID string, includeDeleted bool) (*models.IDPUser, error) {
	set := 0
	if id > 0 {
		set++
	}
	if username != "" {
		set++
	}
	if externalID != "" {
		set++
	}
	if set > 1 {
		return nil, status.Error(codes.InvalidArgument, "provide at most one of id, username, or external_id")
	}
	query := s.db.WithContext(ctx).Model(&models.IDPUser{})
	switch {
	case id > 0:
		query = query.Where("id = ?", id)
	case username != "":
		query = query.Where("lower(username) = ?", strings.ToLower(username))
	case externalID != "":
		query = query.Where("external_id = ?", externalID)
	default:
		return nil, status.Error(codes.InvalidArgument, "one of id, username, or external_id is required")
	}
	var user models.IDPUser
	if err := query.First(&user).Error; err != nil {
		if errors.Is(err, gorm.ErrRecordNotFound) {
			return nil, status.Error(codes.NotFound, "user not found")
		}
		return nil, grpcErr(err)
	}
	if !includeDeleted && user.DeletedAt != nil {
		return nil, status.Error(codes.NotFound, "user not found")
	}
	return &user, nil
}

// GetIDPUser returns a user located by id, username, or external_id (at most
// one). A missing user returns NotFound. Tombstoned (deprovisioned) users are
// reported as NotFound unless include_deleted is set (F-28.3).
func (s *Server) GetIDPUser(ctx context.Context, req *dbpb.GetIDPUserRequest) (*dbpb.IDPUser, error) {
	user, err := s.getUser(ctx, req.GetId(), req.GetUsername(), req.GetExternalId(), req.GetIncludeDeleted())
	if err != nil {
		return nil, err
	}
	return s.userProto(ctx, user)
}

// idpUserColumnRule describes one pushdown-capable column of the user table:
// its NAME and whether it HOLDS BOOLEANS (compared literally) or STRINGS
// (subject to the predicate's case sensitivity).
type idpUserColumnRule struct {
	column  string
	boolean bool
}

// idpUserPushdownColumns closes the generic equality algebra (F-28.4 Slice 2
// refinement): the attributes a ListIDPUsers predicate may constrain, mapped
// to their columns. Deliberately FINITE — an unknown attribute is
// InvalidArgument, so typos fail loudly instead of silently widening the
// scan; extending the alphabet is a conscious addition here and in the
// translators upstream. Indexed columns (username, external_id, email)
// yield usable WHERE clauses.
var idpUserPushdownColumns = map[string]idpUserColumnRule{
	"username":    {column: "username"},
	"external_id": {column: "external_id"},
	"email":       {column: "email"},
	"first_name":  {column: "first_name"},
	"last_name":   {column: "last_name"},
	"active":      {column: "active", boolean: true},
	"provisioned": {column: "provisioned", boolean: true},
}

// idpUserListingQuery builds the CONDITIONAL query for user listings/counts:
// the tombstone exclusion (unless include_deleted) plus the generic equality
// predicates EVALUATED HERE (server-side pushdown — callers deal only with
// matching rows, so the transfer scales with the answer, not the population;
// F-28.4 Slice 2 refinement). Ordering is LEFT TO THE CALLER (lists order by
// id; the count aggregates).
func (s *Server) idpUserListingQuery(ctx context.Context, req *dbpb.ListIDPUsersRequest) (*gorm.DB, error) {
	query := s.db.WithContext(ctx).Model(&models.IDPUser{})
	if !req.GetIncludeDeleted() {
		query = query.Where("deleted_at IS NULL")
	}
	for _, pred := range req.GetGenericPredicate() {
		rule, ok := idpUserPushdownColumns[pred.GetAttribute()]
		if !ok {
			return nil, status.Errorf(codes.InvalidArgument, "unknown user filter attribute: %q", pred.GetAttribute())
		}
		if rule.boolean {
			// Boolean predicates demand the LITERAL constants (silent
			// coercion of garbage to false would widen scans invisibly).
			bv := pred.GetValue()
			if bv != "true" && bv != "false" {
				return nil, status.Errorf(codes.InvalidArgument, "boolean predicate %q expects \"true\" or \"false\", got %q", pred.GetAttribute(), bv)
			}
			query = query.Where(rule.column+" = ?", bv == "true")
			continue
		}
		if pred.GetCaseSensitive() {
			query = query.Where(rule.column+" = ?", pred.GetValue())
		} else {
			// Directory convention: loose (casefolded) string matching.
			query = query.Where("LOWER("+rule.column+") = LOWER(?)", pred.GetValue())
		}
	}
	return query, nil
}

// ListIDPUsers returns registered users ORDERED BY ID, narrowed by the
// request's conditions (see idpUserListingQuery). Tombstoned (deprovisioned)
// users are excluded unless include_deleted is set (F-28.3).
func (s *Server) ListIDPUsers(ctx context.Context, req *dbpb.ListIDPUsersRequest) (*dbpb.ListIDPUsersResponse, error) {
	query, err := s.idpUserListingQuery(ctx, req)
	if err != nil {
		return nil, err
	}
	var users []models.IDPUser
	if err := query.Order("id").Find(&users).Error; err != nil {
		return nil, grpcErr(err)
	}
	if err := s.hydrateUserRolesBatch(ctx, users); err != nil {
		return nil, grpcErr(err)
	}
	response := &dbpb.ListIDPUsersResponse{}
	for i := range users {
		response.Users = append(response.Users, toProtoIDPUser(&users[i]))
	}
	return response, nil
}

// CountIDPUsers tallies the users satisfying the request's conditions (SAME
// conditions as ListIDPUsers — tombstone inclusion + generic predicates)
// WITHOUT transferring the rows: a single COUNT(*) aggregate computed in the
// database (F-28.4 Slice 2 refinement — callers measuring the directory or
// a filtered slice pay for one integer, not the population).
func (s *Server) CountIDPUsers(ctx context.Context, req *dbpb.ListIDPUsersRequest) (*dbpb.ListIDPUsersResponse, error) {
	query, err := s.idpUserListingQuery(ctx, req)
	if err != nil {
		return nil, err
	}
	var count int64
	if err := query.Count(&count).Error; err != nil {
		return nil, grpcErr(err)
	}
	return &dbpb.ListIDPUsersResponse{Count: int32(count)}, nil
}

// UpdateIDPUser updates a user's PROFILE fields. Supplied-value semantics
// (matching the historic behaviour): a non-empty field is applied; an empty
// one leaves the current value untouched. A tombstoned user (F-28.3) is
// reported NotFound — revival is exclusively ReactivateIDPUser's job.
//
// Ownership of the lifecycle fields (F-28.3): `active` and the tombstone
// belong to the state RPCs (Activate/Deactivate/Delete/Reactivate),
// `provisioned` is settled at birth (sticky through deprovisioning), and the
// temporal-credential pair is written by the break-glass coinage and the
// hygiene sweep. None of them is editable here — proto3's omitted-means-zero
// would otherwise let a routine profile update silently flip them.
func (s *Server) UpdateIDPUser(ctx context.Context, req *dbpb.UpdateIDPUserRequest) (*dbpb.IDPUser, error) {
	u := req.GetUser()
	if u == nil || u.GetId() <= 0 {
		return nil, status.Error(codes.InvalidArgument, "id is required")
	}
	id, err := parseUserID(u.GetId())
	if err != nil {
		return nil, err
	}
	var user models.IDPUser
	if err := s.db.WithContext(ctx).Where("id = ?", id).First(&user).Error; err != nil {
		if errors.Is(err, gorm.ErrRecordNotFound) {
			return nil, status.Error(codes.NotFound, "user not found")
		}
		return nil, grpcErr(err)
	}
	if user.DeletedAt != nil {
		return nil, status.Error(codes.NotFound, "user not found")
	}
	if u.GetFirstName() != "" {
		user.FirstName = u.GetFirstName()
	}
	if u.GetLastName() != "" {
		user.LastName = u.GetLastName()
	}
	if u.GetEmail() != "" {
		user.Email = u.GetEmail()
	}
	// Username is MUTABLE (F-28.4: it is metadata, not deep identity) but
	// UNIQUE: a rename onto someone else's username is AlreadyExists.
	// Case-folded comparisons mirror the lookup semantics.
	if nu := u.GetUsername(); nu != "" && !strings.EqualFold(nu, user.Username) {
		var clash models.IDPUser
		err := s.db.WithContext(ctx).
			Where("lower(username) = ? AND id <> ? AND deleted_at IS NULL", strings.ToLower(nu), id).
			First(&clash).Error
		switch {
		case errors.Is(err, gorm.ErrRecordNotFound):
			user.Username = nu
		case err != nil:
			return nil, grpcErr(err)
		default:
			return nil, status.Error(codes.AlreadyExists, "a user with that username already exists")
		}
	}
	user.UsernameKey = strings.ToLower(strings.TrimSpace(user.Username))
	if u.GetPasswordHash() != "" {
		user.PasswordHash = u.GetPasswordHash()
	}
	if ext := u.GetExternalId(); ext != "" {
		user.ExternalID = ext
	}
	user.UpdatedAt = time.Now().UTC()
	txErr := s.db.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		if err := tx.Save(&user).Error; err != nil {
			return err
		}
		if req.GetRolesSet() {
			return s.syncUserManualBindingsTx(tx, user.ID, u.GetRoles())
		}
		return nil
	})
	if txErr != nil {
		return nil, grpcErr(txErr)
	}
	return s.userProto(ctx, &user)
}

// ReplaceIDPUserProfile DEFINITELY replaces a user's tracked profile fields
// (F-28.4 Slice 2 — the SCIM PUT semantics). Unlike UpdateIDPUser's
// supplied-value semantics (omitted ⇒ leave unchanged), here every flat field
// is SET to the supplied value and an omitted field takes its DEFAULT:
// names/email ⇒ "", roles ⇒ reset to none, active ⇒ true (signaled by the
// optional's presence). This is what makes PUT expressible over proto3, whose
// omitted-means-zero otherwise conflates "absent" with "the zero value".
//
// Guards:
//   - username is REQUIRED (InvalidArgument when empty); renaming onto another
//     user's username is AlreadyExists (case-folded, mirroring the lookups).
//   - external_id is IMMUTABLE: a supplied value differing from the row's
//     current one is InvalidArgument (the corporate link is sticky — altering
//     it would orphan the re-provisioning match key). Equal or absent is a
//     no-op.
//   - a tombstoned (deprovisioned) user is NotFound — revival is exclusively
//     ReactivateIDPUser's job.
//
// Never touched here (owned elsewhere, F-28.3): the tombstone, `provisioned`,
// the password/temporal credentials, and the lockout state.
func (s *Server) ReplaceIDPUserProfile(ctx context.Context, req *dbpb.ReplaceIDPUserProfileRequest) (*dbpb.IDPUser, error) {
	if req.GetId() <= 0 {
		return nil, status.Error(codes.InvalidArgument, "id is required")
	}
	id, err := parseUserID(req.GetId())
	if err != nil {
		return nil, err
	}
	if req.GetUsername() == "" {
		return nil, status.Error(codes.InvalidArgument, "username is required")
	}
	var user models.IDPUser
	if err := s.db.WithContext(ctx).Where("id = ?", id).First(&user).Error; err != nil {
		if errors.Is(err, gorm.ErrRecordNotFound) {
			return nil, status.Error(codes.NotFound, "user not found")
		}
		return nil, grpcErr(err)
	}
	if user.DeletedAt != nil {
		return nil, status.Error(codes.NotFound, "user not found")
	}
	// external_id is immutable: a differing supplied value is rejected. Exact
	// comparison (corporate identifiers are case-sensitive links).
	if ext := req.GetExternalId(); ext != "" && ext != user.ExternalID {
		return nil, status.Error(codes.InvalidArgument, "external_id is immutable")
	}
	// Definite replace of the flat fields (omitted ⇒ default). Roles are
	// reconciled as the manual-lane binding set below (omitted ⇒ none).
	user.FirstName = req.GetFirstName()
	user.LastName = req.GetLastName()
	user.Email = req.GetEmail()
	// active: presence-signaled (the optional generates a *bool field);
	// omitted ⇒ the default (true).
	if a := req.Active; a != nil {
		user.Active = *a
	} else {
		user.Active = true
	}
	// Username rename with the uniqueness guard (case-folded).
	if nu := req.GetUsername(); !strings.EqualFold(nu, user.Username) {
		var clash models.IDPUser
		cerr := s.db.WithContext(ctx).
			Where("lower(username) = ? AND id <> ? AND deleted_at IS NULL", strings.ToLower(nu), id).
			First(&clash).Error
		switch {
		case errors.Is(cerr, gorm.ErrRecordNotFound):
			user.Username = nu
		case cerr != nil:
			return nil, grpcErr(cerr)
		default:
			return nil, status.Error(codes.AlreadyExists, "a user with that username already exists")
		}
	}
	user.UsernameKey = strings.ToLower(strings.TrimSpace(user.Username))
	user.UpdatedAt = time.Now().UTC()
	txErr := s.db.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		if err := tx.Save(&user).Error; err != nil {
			return err
		}
		return s.syncUserManualBindingsTx(tx, user.ID, req.GetRoles())
	})
	if txErr != nil {
		return nil, grpcErr(txErr)
	}
	return s.userProto(ctx, &user)
}

// DeleteIDPUser deprovisions a user by ID (F-28.3 soft delete): it sets the
// tombstone, marks the user inactive, and zeroes the password hash so no
// leftover credential can revive the record. The row — identity, roles,
// history — is retained so every historical actor reference stays resolvable,
// and re-provisioning reactivates the same stable-id row. A missing user
// returns NotFound; repeating the delete is idempotent.
func (s *Server) DeleteIDPUser(ctx context.Context, req *dbpb.DeleteIDPUserRequest) (*dbpb.IDPUser, error) {
	if req.GetId() <= 0 {
		return nil, status.Error(codes.InvalidArgument, "id is required")
	}
	id, err := parseUserID(req.GetId())
	if err != nil {
		return nil, err
	}
	var user models.IDPUser
	if err := s.db.WithContext(ctx).Where("id = ?", id).First(&user).Error; err != nil {
		if errors.Is(err, gorm.ErrRecordNotFound) {
			return nil, status.Error(codes.NotFound, "user not found")
		}
		return nil, grpcErr(err)
	}
	// Idempotent: an already-deprovisioned user is returned unchanged.
	if user.DeletedAt != nil {
		return s.userProto(ctx, &user)
	}
	now := time.Now().UTC()
	user.DeletedAt = &now
	user.Active = false
	user.PasswordHash = ""
	user.UsernameKey = strings.ToLower(strings.TrimSpace(user.Username))
	user.UpdatedAt = now
	if err := s.db.WithContext(ctx).Save(&user).Error; err != nil {
		return nil, grpcErr(err)
	}
	return s.userProto(ctx, &user)
}

// setUserState applies a lifecycle transition to a user by ID (missing user
// is NotFound) and saves it. The caller prepares the desired state on user.
func (s *Server) setUserState(ctx context.Context, id uint, prepare func(*models.IDPUser)) (*dbpb.IDPUser, error) {
	var user models.IDPUser
	if err := s.db.WithContext(ctx).Where("id = ?", id).First(&user).Error; err != nil {
		if errors.Is(err, gorm.ErrRecordNotFound) {
			return nil, status.Error(codes.NotFound, "user not found")
		}
		return nil, grpcErr(err)
	}
	prepare(&user)
	user.UpdatedAt = time.Now().UTC()
	if err := s.db.WithContext(ctx).Save(&user).Error; err != nil {
		return nil, grpcErr(err)
	}
	return s.userProto(ctx, &user)
}

// ActivateIDPUser activates a deactivated user (active=true), restoring
// authentication eligibility; credentials are untouched (F-28.3). Activating
// an already-active user is idempotent.
func (s *Server) ActivateIDPUser(ctx context.Context, req *dbpb.UserStateChangeRequest) (*dbpb.IDPUser, error) {
	if req.GetId() <= 0 {
		return nil, status.Error(codes.InvalidArgument, "id is required")
	}
	id, err := parseUserID(req.GetId())
	if err != nil {
		return nil, err
	}
	return s.setUserState(ctx, id, func(user *models.IDPUser) { user.Active = true })
}

// DeactivateIDPUser deactivates an active user ("on leave"): active=false,
// the row and its credentials are retained (F-28.3). Deactivating an
// already-deactivated user is idempotent.
func (s *Server) DeactivateIDPUser(ctx context.Context, req *dbpb.UserStateChangeRequest) (*dbpb.IDPUser, error) {
	if req.GetId() <= 0 {
		return nil, status.Error(codes.InvalidArgument, "id is required")
	}
	id, err := parseUserID(req.GetId())
	if err != nil {
		return nil, err
	}
	return s.setUserState(ctx, id, func(user *models.IDPUser) { user.Active = false })
}

// ReactivateIDPUser clears a deprovisioned user's tombstone (rehire):
// active=true, the password hash is zeroed (fresh credentials must be
// reinstated by the rightful source), and the same stable ID and all history
// are preserved (F-28.3). Reactivating a non-tombstoned user is idempotent
// (it merely activates).
func (s *Server) ReactivateIDPUser(ctx context.Context, req *dbpb.UserStateChangeRequest) (*dbpb.IDPUser, error) {
	if req.GetId() <= 0 {
		return nil, status.Error(codes.InvalidArgument, "id is required")
	}
	id, err := parseUserID(req.GetId())
	if err != nil {
		return nil, err
	}
	return s.setUserState(ctx, id, func(user *models.IDPUser) {
		user.DeletedAt = nil
		user.Active = true
		user.PasswordHash = ""
	})
}

// ExpireTemporaryPassword zeros a user's TEMPORAL (short-lived) credential
// (F-28.3 break-glass hygiene): the hash and its validity window are cleared
// WITHOUT touching the user's active state or standing password. A missing
// user returns NotFound; expiring a user with no temporal credential is a
// no-op. Map-based update so the empties actually persist (a struct Save
// skips zero values, including the nil window pointer).
func (s *Server) ExpireTemporaryPassword(ctx context.Context, req *dbpb.ExpireTemporaryPasswordRequest) (*dbpb.IDPUser, error) {
	if req.GetId() <= 0 {
		return nil, status.Error(codes.InvalidArgument, "id is required")
	}
	id, err := parseUserID(req.GetId())
	if err != nil {
		return nil, err
	}
	var user models.IDPUser
	if err := s.db.WithContext(ctx).Where("id = ?", id).First(&user).Error; err != nil {
		if errors.Is(err, gorm.ErrRecordNotFound) {
			return nil, status.Error(codes.NotFound, "user not found")
		}
		return nil, grpcErr(err)
	}
	if user.TemporaryPasswordHash == "" && user.TemporaryPasswordValidUntil == nil {
		// No temporal credential: nothing to expire.
		return s.userProto(ctx, &user)
	}
	result := s.db.WithContext(ctx).Model(&user).Where("id = ?", user.ID).Updates(map[string]any{
		"temporary_password_hash":        "",
		"temporary_password_valid_until": nil, // write the NULL
		"updated_at":                     time.Now().UTC(),
	})
	if result.Error != nil {
		return nil, grpcErr(result.Error)
	}
	user.TemporaryPasswordHash = ""
	user.TemporaryPasswordValidUntil = nil
	return s.userProto(ctx, &user)
}

// ---------------------------------------------------------------------------
// IdP API keys (F-25)
// ---------------------------------------------------------------------------

// apiKeyLockoutForever is the instant used to record a permanent API-key
// lockout (one whose configured duration is zero): a far-future time that
// keeps the user locked out until an admin resets the lockout.
var apiKeyLockoutForever = time.Date(9999, 12, 31, 23, 59, 59, 0, time.UTC)

// CreateAPIKey stores a new API key. The caller (the IdP) supplies the key's
// hash and prefix (it generated and hashed the plaintext); the database
// assigns the key's id. A key whose owner does not exist is InvalidArgument.
func (s *Server) CreateAPIKey(ctx context.Context, req *dbpb.CreateIDPAPIKeyRequest) (*dbpb.IDPAPIKey, error) {
	k := req.GetKey()
	if k == nil || k.GetOwnerId() <= 0 {
		return nil, status.Error(codes.InvalidArgument, "owner_id is required")
	}
	if k.GetKeyHash() == "" {
		return nil, status.Error(codes.InvalidArgument, "key_hash is required")
	}
	ownerID, err := parseUserID(k.GetOwnerId())
	if err != nil {
		return nil, err
	}
	var owner models.IDPUser
	if err := s.db.WithContext(ctx).Where("id = ?", ownerID).First(&owner).Error; err != nil {
		if errors.Is(err, gorm.ErrRecordNotFound) {
			return nil, status.Error(codes.InvalidArgument, "owner user not found")
		}
		return nil, grpcErr(err)
	}
	key := &models.IDPAPIKey{
		OwnerID:       ownerID,
		Description:   k.GetDescription(),
		KeyHash:       k.GetKeyHash(),
		KeyPrefix:     k.GetKeyPrefix(),
		PipelineScope: uintsFromInt64(k.GetPipelineScope()),
	}
	if ts := k.GetExpiresAt(); ts != nil {
		key.ExpiresAt = ts.AsTime()
	}
	if err := s.db.WithContext(ctx).Create(key).Error; err != nil {
		return nil, grpcErr(err)
	}
	return toProtoIDPAPIKey(key), nil
}

// GetAPIKey returns a key by id. A missing key returns NotFound.
func (s *Server) GetAPIKey(ctx context.Context, req *dbpb.GetIDPAPIKeyRequest) (*dbpb.IDPAPIKey, error) {
	if req.GetId() <= 0 {
		return nil, status.Error(codes.InvalidArgument, "id is required")
	}
	id, err := parseAPIKeyID(req.GetId())
	if err != nil {
		return nil, err
	}
	var key models.IDPAPIKey
	if err := s.db.WithContext(ctx).Where("id = ?", id).First(&key).Error; err != nil {
		if errors.Is(err, gorm.ErrRecordNotFound) {
			return nil, status.Error(codes.NotFound, "api key not found")
		}
		return nil, grpcErr(err)
	}
	return toProtoIDPAPIKey(&key), nil
}

// ListAPIKeys returns API keys, ordered by id. When owner_id is set only that
// user's keys are returned; when empty, all keys in the system are returned.
func (s *Server) ListAPIKeys(ctx context.Context, req *dbpb.ListIDPAPIKeysRequest) (*dbpb.ListIDPAPIKeysResponse, error) {
	query := s.db.WithContext(ctx).Model(&models.IDPAPIKey{})
	if req.GetOwnerId() > 0 {
		ownerID, err := parseUserID(req.GetOwnerId())
		if err != nil {
			return nil, err
		}
		query = query.Where("owner_id = ?", ownerID)
	}
	var keys []models.IDPAPIKey
	if err := query.Order("id").Find(&keys).Error; err != nil {
		return nil, grpcErr(err)
	}
	response := &dbpb.ListIDPAPIKeysResponse{}
	for i := range keys {
		response.Keys = append(response.Keys, toProtoIDPAPIKey(&keys[i]))
	}
	return response, nil
}

// UpdateAPIKey edits a key's description, expiration, and/or pipeline scope
// without changing its secret (a "renew"). Only the fields whose has_* flag is
// set are changed: has_description applies key.description, has_expires_at
// applies key.expires_at (a zero timestamp means the key never expires), and
// has_pipeline_scope applies key.pipeline_scope (an empty value means the key
// is not limited). A missing key returns NotFound.
func (s *Server) UpdateAPIKey(ctx context.Context, req *dbpb.UpdateIDPAPIKeyRequest) (*dbpb.IDPAPIKey, error) {
	k := req.GetKey()
	if k == nil || k.GetId() <= 0 {
		return nil, status.Error(codes.InvalidArgument, "id is required")
	}
	id, err := parseAPIKeyID(k.GetId())
	if err != nil {
		return nil, err
	}
	var key models.IDPAPIKey
	if err := s.db.WithContext(ctx).Where("id = ?", id).First(&key).Error; err != nil {
		if errors.Is(err, gorm.ErrRecordNotFound) {
			return nil, status.Error(codes.NotFound, "api key not found")
		}
		return nil, grpcErr(err)
	}
	if req.GetHasDescription() {
		key.Description = k.GetDescription()
	}
	if req.GetHasExpiresAt() {
		if ts := k.GetExpiresAt(); ts != nil {
			key.ExpiresAt = ts.AsTime()
		} else {
			key.ExpiresAt = time.Time{}
		}
	}
	if req.GetHasPipelineScope() {
		key.PipelineScope = uintsFromInt64(k.GetPipelineScope())
	}
	key.UpdatedAt = time.Now().UTC()
	if err := s.db.WithContext(ctx).Save(&key).Error; err != nil {
		return nil, grpcErr(err)
	}
	return toProtoIDPAPIKey(&key), nil
}

// RotateAPIKey replaces a key's secret: it stores the new key's hash and
// prefix (the caller generated and hashed the new plaintext), invalidating
// the previous one. The key's id, description, expiration, and pipeline scope
// are unchanged. A missing key returns NotFound.
func (s *Server) RotateAPIKey(ctx context.Context, req *dbpb.RotateIDPAPIKeyRequest) (*dbpb.IDPAPIKey, error) {
	if req.GetId() <= 0 {
		return nil, status.Error(codes.InvalidArgument, "id is required")
	}
	if req.GetKeyHash() == "" {
		return nil, status.Error(codes.InvalidArgument, "key_hash is required")
	}
	id, err := parseAPIKeyID(req.GetId())
	if err != nil {
		return nil, err
	}
	var key models.IDPAPIKey
	if err := s.db.WithContext(ctx).Where("id = ?", id).First(&key).Error; err != nil {
		if errors.Is(err, gorm.ErrRecordNotFound) {
			return nil, status.Error(codes.NotFound, "api key not found")
		}
		return nil, grpcErr(err)
	}
	key.KeyHash = req.GetKeyHash()
	key.KeyPrefix = req.GetKeyPrefix()
	key.UpdatedAt = time.Now().UTC()
	if err := s.db.WithContext(ctx).Save(&key).Error; err != nil {
		return nil, grpcErr(err)
	}
	return toProtoIDPAPIKey(&key), nil
}

// DeleteAPIKey removes a key by id. A missing key returns NotFound.
func (s *Server) DeleteAPIKey(ctx context.Context, req *dbpb.DeleteIDPAPIKeyRequest) (*emptypb.Empty, error) {
	if req.GetId() <= 0 {
		return nil, status.Error(codes.InvalidArgument, "id is required")
	}
	id, err := parseAPIKeyID(req.GetId())
	if err != nil {
		return nil, err
	}
	var key models.IDPAPIKey
	if err := s.db.WithContext(ctx).Where("id = ?", id).First(&key).Error; err != nil {
		if errors.Is(err, gorm.ErrRecordNotFound) {
			return nil, status.Error(codes.NotFound, "api key not found")
		}
		return nil, grpcErr(err)
	}
	if err := s.db.WithContext(ctx).Delete(&key).Error; err != nil {
		return nil, grpcErr(err)
	}
	return &emptypb.Empty{}, nil
}

// AdjustAPIKeyLockout applies a delta to a user's API-key failure counter
// (floored at zero) and, when has_lockout, sets or clears the lockout
// instant (F-25). The lockout ACCOUNTING formerly lived inside VerifyAPIKey;
// it moved here because Argon2ID verification (salted KDF) happens in the
// IdP, which now owns the adjustment. A missing user is NotFound.
func (s *Server) AdjustAPIKeyLockout(ctx context.Context, req *dbpb.AdjustAPIKeyLockoutRequest) (*dbpb.IDPUser, error) {
	userID, err := parseUserID(req.GetUserId())
	if err != nil {
		return nil, status.Error(codes.InvalidArgument, "user_id is required")
	}
	var user models.IDPUser
	if err := s.db.WithContext(ctx).Where("id = ?", userID).First(&user).Error; err != nil {
		if errors.Is(err, gorm.ErrRecordNotFound) {
			return nil, status.Error(codes.NotFound, "user not found")
		}
		return nil, grpcErr(err)
	}
	count := int(user.APIKeyFailedCount) + int(req.GetFailedDelta())
	if count < 0 {
		count = 0
	}
	// Explicit lockout intent: lockout_until PRESENT = set it; ABSENT = clear
	// it (NULL). Judged by the timestamp's presence, so the caller expresses
	// intent unambiguously.
	intent := req.GetLockoutUntil()
	// Map-based update: a struct Save would SKIP zero values (including a nil
	// pointer), leaving a cleared counter or lockout stuck in the database.
	cols := map[string]any{"api_key_failed_count": count}
	if tu := intent.AsTime(); intent != nil && !tu.IsZero() {
		cols["api_key_locked_until"] = tu
	} else {
		cols["api_key_locked_until"] = nil // write the NULL
	}
	cols["updated_at"] = time.Now().UTC()
	result := s.db.WithContext(ctx).Model(&user).Where("id = ?", user.ID).Updates(cols)
	if result.Error != nil {
		return nil, grpcErr(result.Error)
	}
	user.APIKeyFailedCount = count
	if tu := intent.AsTime(); intent != nil && !tu.IsZero() {
		user.APIKeyLockedUntil = &tu
	} else {
		user.APIKeyLockedUntil = nil
	}
	return s.userProto(ctx, &user)
}

// ResetAPIKeyLockout clears a user's API-key lockout state (the failed
// counter and the lockout instant). A missing user returns NotFound.
func (s *Server) ResetAPIKeyLockout(ctx context.Context, req *dbpb.ResetIDPAPIKeyLockoutRequest) (*emptypb.Empty, error) {
	if req.GetUserId() <= 0 {
		return nil, status.Error(codes.InvalidArgument, "user_id is required")
	}
	id, err := parseUserID(req.GetUserId())
	if err != nil {
		return nil, err
	}
	var user models.IDPUser
	if err := s.db.WithContext(ctx).Where("id = ?", id).First(&user).Error; err != nil {
		if errors.Is(err, gorm.ErrRecordNotFound) {
			return nil, status.Error(codes.NotFound, "user not found")
		}
		return nil, grpcErr(err)
	}
	// Map-based update so the zeros actually persist (a struct Save skips
	// zero values, including the nil lockout pointer).
	result := s.db.WithContext(ctx).Model(&user).Where("id = ?", user.ID).Updates(map[string]any{
		"api_key_failed_count": 0,
		"api_key_locked_until": nil,
		"updated_at":           time.Now().UTC(),
	})
	if result.Error != nil {
		return nil, grpcErr(result.Error)
	}
	return &emptypb.Empty{}, nil
}

// listAPIKeysByOwner returns a user's API keys, ordered by id.
func (s *Server) listAPIKeysByOwner(ctx context.Context, ownerID uint) ([]models.IDPAPIKey, error) {
	var keys []models.IDPAPIKey
	if err := s.db.WithContext(ctx).Where("owner_id = ?", ownerID).Order("id").Find(&keys).Error; err != nil {
		return nil, grpcErr(err)
	}
	return keys, nil
}

// parseAPIKeyID narrows a key ID to the database's numeric primary key.
// Zero is the proto3 "unset" sentinel and is rejected.
func parseAPIKeyID(id int64) (uint, error) {
	if id <= 0 {
		return 0, status.Error(codes.InvalidArgument, "invalid api key id")
	}
	return uint(id), nil
}

// uintsFromInt64 converts a proto int64 list to a uint list (the model's
// pipeline-scope type).
func uintsFromInt64(in []int64) []uint {
	out := make([]uint, len(in))
	for i, v := range in {
		out[i] = uint(v)
	}
	return out
}

// parseUserID narrows a user ID to the database's numeric primary key.
// Zero is the proto3 "unset" sentinel and is rejected.
func parseUserID(id int64) (uint, error) {
	if id <= 0 {
		return 0, status.Error(codes.InvalidArgument, "invalid user id")
	}
	return uint(id), nil
}

// nonNilRoles returns a non-nil slice so that an empty role set is stored as
// an empty JSON array rather than null.
func nonNilRoles(roles []string) []string {
	if roles == nil {
		return []string{}
	}
	return roles
}

// ---------------------------------------------------------------------------
// Service accounts (F-26)
// ---------------------------------------------------------------------------
//
// A service account is a non-human identity with two API-key slots. The IdP
// generates and encodes the keys with Argon2ID (the pepper prepended to the
// KDF input; the salt is embedded in the encoding) and persists the
// encodings here; the Database service stores
// them opaquely and never sees the plaintext. The IdP does the salted-hash
// comparison itself (like password verification, against the stored
// hash+salt); this service only persists state and manages the lockout.

// saPrincipalKind is the RoleBinding principal kind for a service account.
const saPrincipalKind = "service-account"

// saLockoutForever is the instant used to record a permanent service-account
// key lockout (one whose configured duration is zero): a far-future time that
// keeps the account locked out until an admin resets the lockout.
var saLockoutForever = time.Date(9999, 12, 31, 23, 59, 59, 0, time.UTC)

// parseServiceAccountID narrows an account ID to the database's numeric
// primary key. Zero is the proto3 "unset" sentinel and is rejected.
func parseServiceAccountID(id int64) (uint, error) {
	if id <= 0 {
		return 0, status.Error(codes.InvalidArgument, "invalid service account id")
	}
	return uint(id), nil
}

// serviceAccountPrincipalID renders an account's numeric primary key as the
// string principal id used on RoleBinding rows and the wire.
func serviceAccountPrincipalID(id uint) string {
	return strconv.FormatUint(uint64(id), 10)
}

// serviceAccountKeyToProto renders a key slot as its Database-service form.
func serviceAccountKeyToProto(k *models.ServiceAccountKey) *dbpb.ServiceAccountKey {
	out := &dbpb.ServiceAccountKey{
		Id:               int64(k.ID),
		ServiceAccountId: int64(k.ServiceAccountID),
		Slot:             int32(k.Slot),
		KeyHash:          k.KeyHash,
		KeyPrefix:        k.KeyPrefix,
		Generation:       int32(k.Generation),
	}
	if !k.RotatedAt.IsZero() {
		out.RotatedAt = timestamppb.New(k.RotatedAt)
	}
	return out
}

// serviceAccountToProto renders an account (loading its key slots and role
// bindings) as its Database-service form.
func (s *Server) serviceAccountToProto(ctx context.Context, acc *models.ServiceAccount) (*dbpb.ServiceAccount, error) {
	var keys []models.ServiceAccountKey
	if err := s.db.WithContext(ctx).Where("service_account_id = ?", acc.ID).Order("slot").Find(&keys).Error; err != nil {
		return nil, grpcErr(err)
	}
	var bindings []models.RoleBinding
	if err := s.db.WithContext(ctx).
		Where("principal_kind = ? AND principal_id = ?", saPrincipalKind, serviceAccountPrincipalID(acc.ID)).
		Find(&bindings).Error; err != nil {
		return nil, grpcErr(err)
	}
	roles := make([]string, 0, len(bindings))
	for i := range bindings {
		roles = append(roles, bindings[i].RoleName)
	}
	out := &dbpb.ServiceAccount{
		Id:          int64(acc.ID),
		LoginName:   acc.LoginName,
		DisplayName: acc.DisplayName,
		Description: acc.Description,
		Disabled:    acc.Disabled,
		CreatedBy:   acc.CreatedBy,
		UpdatedBy:   acc.UpdatedBy,
		Revision:    int64(acc.Revision),
		Roles:       roles,
		CreatedAt:   timestamppb.New(acc.CreatedAt),
		UpdatedAt:   timestamppb.New(acc.UpdatedAt),
	}
	if acc.DeletedAt != nil {
		out.DeletedAt = timestamppb.New(*acc.DeletedAt)
	}
	if !acc.KeyLockedUntil.IsZero() {
		out.KeyLockedUntil = timestamppb.New(acc.KeyLockedUntil)
	}
	for i := range keys {
		out.Keys = append(out.Keys, serviceAccountKeyToProto(&keys[i]))
	}
	return out, nil
}

// getServiceAccount loads an account by id or login name. When includeDeleted
// is false a deleted (tombstoned) account is treated as NotFound.
func (s *Server) getServiceAccount(ctx context.Context, id int64, loginName string, includeDeleted bool) (*models.ServiceAccount, error) {
	// The model embeds gorm.Model, whose DeletedAt makes GORM append
	// `deleted_at IS NULL` to EVERY query. The tombstone is an explicit
	// field the service controls (not GORM's soft delete), so an
	// include_deleted read must bypass that implicit filter with Unscoped —
	// otherwise a tombstoned account is never found even when asked for.
	query := s.db.WithContext(ctx).Model(&models.ServiceAccount{})
	if includeDeleted {
		query = query.Unscoped()
	}
	if id > 0 {
		query = query.Where("id = ?", id)
	} else {
		query = query.Where("login_name = ?", loginName)
	}
	var acc models.ServiceAccount
	if err := query.First(&acc).Error; err != nil {
		if errors.Is(err, gorm.ErrRecordNotFound) {
			return nil, status.Error(codes.NotFound, "service account not found")
		}
		return nil, grpcErr(err)
	}
	if !includeDeleted && acc.DeletedAt != nil {
		return nil, status.Error(codes.NotFound, "service account not found")
	}
	return &acc, nil
}

// checkServiceAccountRevision rejects a mutation that carries a stale revision
// (a concurrent mutation), so a conflicting rotation or lifecycle change is
// not silently overwritten.
func checkServiceAccountRevision(acc *models.ServiceAccount, revision int64) error {
	if int64(acc.Revision) != revision {
		return status.Error(codes.Aborted, "revision mismatch: the account was modified concurrently")
	}
	return nil
}

// CreateServiceAccount atomically creates a service account, both of its key
// slots, and its role bindings in one transaction. The caller (the IdP)
// supplies both slots' salted hashes, salts, and prefixes (it generated and
// hashed the plaintexts); the database assigns the account's id. A duplicate
// login name is AlreadyExists.
func (s *Server) CreateServiceAccount(ctx context.Context, req *dbpb.CreateServiceAccountRequest) (*dbpb.ServiceAccount, error) {
	acc := req.GetAccount()
	if acc == nil || acc.GetLoginName() == "" {
		return nil, status.Error(codes.InvalidArgument, "login_name is required")
	}
	keys := req.GetKeys()
	if len(keys) != 2 {
		return nil, status.Error(codes.InvalidArgument, "exactly two key slots are required")
	}
	// A duplicate login name is rejected (the name is immutable and reserved
	// after deletion, so a new identity cannot impersonate an old one).
	var existing models.ServiceAccount
	if err := s.db.WithContext(ctx).Where("login_name = ?", acc.GetLoginName()).First(&existing).Error; err == nil {
		return nil, status.Error(codes.AlreadyExists, "a service account with that login name already exists")
	} else if !errors.Is(err, gorm.ErrRecordNotFound) {
		return nil, grpcErr(err)
	}
	account := &models.ServiceAccount{
		LoginName:   acc.GetLoginName(),
		DisplayName: acc.GetDisplayName(),
		Description: acc.GetDescription(),
		CreatedBy:   acc.GetCreatedBy(),
		UpdatedBy:   acc.GetCreatedBy(),
	}
	if err := s.db.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		if err := tx.Create(account).Error; err != nil {
			return err
		}
		for _, k := range keys {
			slot := &models.ServiceAccountKey{
				ServiceAccountID: account.ID,
				Slot:             int(k.GetSlot()),
				KeyHash:          k.GetKeyHash(),
				KeyPrefix:        k.GetKeyPrefix(),
				Generation:       1,
				RotatedAt:        time.Now().UTC(),
			}
			if err := tx.Create(slot).Error; err != nil {
				return err
			}
		}
		for _, role := range req.GetRoles() {
			if role == "" {
				continue
			}
			binding := &models.RoleBinding{
				PrincipalKind: saPrincipalKind,
				PrincipalID:   serviceAccountPrincipalID(account.ID),
				RoleName:      role,
			}
			if err := tx.Create(binding).Error; err != nil {
				return err
			}
		}
		return nil
	}); err != nil {
		return nil, grpcErr(err)
	}
	return s.serviceAccountToProto(ctx, account)
}

// GetServiceAccount returns an account (with its key slots and roles) by id or
// login name. A missing account is NotFound; a deleted account is NotFound
// unless include_deleted is set.
func (s *Server) GetServiceAccount(ctx context.Context, req *dbpb.GetServiceAccountRequest) (*dbpb.ServiceAccount, error) {
	if req.GetId() <= 0 && req.GetLoginName() == "" {
		return nil, status.Error(codes.InvalidArgument, "id or login_name is required")
	}
	acc, err := s.getServiceAccount(ctx, req.GetId(), req.GetLoginName(), req.GetIncludeDeleted())
	if err != nil {
		return nil, err
	}
	return s.serviceAccountToProto(ctx, acc)
}

// ListServiceAccounts returns service accounts (with their key slots and
// roles). When include_deleted is false (the default) deleted accounts are
// excluded.
func (s *Server) ListServiceAccounts(ctx context.Context, req *dbpb.ListServiceAccountsRequest) (*dbpb.ListServiceAccountsResponse, error) {
	// The model embeds gorm.Model, whose DeletedAt makes GORM append
	// `deleted_at IS NULL` to EVERY query. The tombstone is an explicit field
	// the service controls (not GORM's soft delete), so an include_deleted
	// listing must bypass that implicit filter with Unscoped — otherwise
	// tombstoned accounts are never returned even when asked for.
	query := s.db.WithContext(ctx).Model(&models.ServiceAccount{})
	if req.GetIncludeDeleted() {
		query = query.Unscoped()
	} else {
		query = query.Where("deleted_at IS NULL")
	}
	var accounts []models.ServiceAccount
	if err := query.Order("id").Find(&accounts).Error; err != nil {
		return nil, grpcErr(err)
	}
	response := &dbpb.ListServiceAccountsResponse{}
	for i := range accounts {
		proto, err := s.serviceAccountToProto(ctx, &accounts[i])
		if err != nil {
			return nil, err
		}
		response.Accounts = append(response.Accounts, proto)
	}
	return response, nil
}

// UpdateServiceAccount edits an account's display name/description (never its
// roles, status, or keys) and bumps its revision. A stale revision is Aborted.
func (s *Server) UpdateServiceAccount(ctx context.Context, req *dbpb.UpdateServiceAccountRequest) (*dbpb.ServiceAccount, error) {
	acc := req.GetAccount()
	if acc == nil || acc.GetId() <= 0 {
		return nil, status.Error(codes.InvalidArgument, "id is required")
	}
	id, err := parseServiceAccountID(acc.GetId())
	if err != nil {
		return nil, err
	}
	var account models.ServiceAccount
	if err := s.db.WithContext(ctx).Where("id = ?", id).First(&account).Error; err != nil {
		if errors.Is(err, gorm.ErrRecordNotFound) {
			return nil, status.Error(codes.NotFound, "service account not found")
		}
		return nil, grpcErr(err)
	}
	if account.DeletedAt != nil {
		return nil, status.Error(codes.NotFound, "service account not found")
	}
	if err := checkServiceAccountRevision(&account, req.GetRevision()); err != nil {
		return nil, err
	}
	if req.GetHasDisplayName() {
		account.DisplayName = acc.GetDisplayName()
	}
	if req.GetHasDescription() {
		account.Description = acc.GetDescription()
	}
	account.Revision++
	account.UpdatedBy = req.GetUpdatedBy()
	account.UpdatedAt = time.Now().UTC()
	if err := s.db.WithContext(ctx).Save(&account).Error; err != nil {
		return nil, grpcErr(err)
	}
	return s.serviceAccountToProto(ctx, &account)
}

// RotateServiceAccountKey replaces one slot's salted hash, salt, and prefix
// (the caller generated and hashed the new plaintext), bumping the slot's
// generation and the account's revision. A stale revision is Aborted. The
// other slot is unchanged.
func (s *Server) RotateServiceAccountKey(ctx context.Context, req *dbpb.RotateServiceAccountKeyRequest) (*dbpb.ServiceAccount, error) {
	if req.GetKeyHash() == "" {
		return nil, status.Error(codes.InvalidArgument, "key_hash is required")
	}
	id, err := parseServiceAccountID(req.GetServiceAccountId())
	if err != nil {
		return nil, err
	}
	var account models.ServiceAccount
	if err := s.db.WithContext(ctx).Where("id = ?", id).First(&account).Error; err != nil {
		if errors.Is(err, gorm.ErrRecordNotFound) {
			return nil, status.Error(codes.NotFound, "service account not found")
		}
		return nil, grpcErr(err)
	}
	if account.DeletedAt != nil {
		return nil, status.Error(codes.NotFound, "service account not found")
	}
	if err := checkServiceAccountRevision(&account, req.GetRevision()); err != nil {
		return nil, err
	}
	if err := s.db.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		var slot models.ServiceAccountKey
		if err := tx.Where("service_account_id = ? AND slot = ?", id, req.GetSlot()).First(&slot).Error; err != nil {
			if errors.Is(err, gorm.ErrRecordNotFound) {
				return status.Error(codes.InvalidArgument, "slot not found")
			}
			return err
		}
		slot.KeyHash = req.GetKeyHash()
		slot.KeyPrefix = req.GetKeyPrefix()
		slot.Generation++
		slot.RotatedAt = time.Now().UTC()
		if err := tx.Save(&slot).Error; err != nil {
			return err
		}
		account.Revision++
		account.UpdatedBy = req.GetUpdatedBy()
		account.UpdatedAt = time.Now().UTC()
		return tx.Save(&account).Error
	}); err != nil {
		return nil, grpcErr(err)
	}
	return s.serviceAccountToProto(ctx, &account)
}

// DisableServiceAccount sets the account's disabled flag (rejecting both keys
// while preserving the hashes and role bindings) and bumps its revision. A
// stale revision is Aborted.
func (s *Server) DisableServiceAccount(ctx context.Context, req *dbpb.ServiceAccountStateRequest) (*dbpb.ServiceAccount, error) {
	return s.setServiceAccountDisabled(ctx, req, true)
}

// EnableServiceAccount clears the account's disabled flag (restoring both keys
// with the same keys and current roles) and bumps its revision. A stale
// revision is Aborted.
func (s *Server) EnableServiceAccount(ctx context.Context, req *dbpb.ServiceAccountStateRequest) (*dbpb.ServiceAccount, error) {
	return s.setServiceAccountDisabled(ctx, req, false)
}

// setServiceAccountDisabled sets (or clears) the account's disabled flag. A
// deleted account cannot be mutated. A stale revision is Aborted.
func (s *Server) setServiceAccountDisabled(ctx context.Context, req *dbpb.ServiceAccountStateRequest, disabled bool) (*dbpb.ServiceAccount, error) {
	if req.GetId() <= 0 {
		return nil, status.Error(codes.InvalidArgument, "id is required")
	}
	id, err := parseServiceAccountID(req.GetId())
	if err != nil {
		return nil, err
	}
	var account models.ServiceAccount
	if err := s.db.WithContext(ctx).Where("id = ?", id).First(&account).Error; err != nil {
		if errors.Is(err, gorm.ErrRecordNotFound) {
			return nil, status.Error(codes.NotFound, "service account not found")
		}
		return nil, grpcErr(err)
	}
	if account.DeletedAt != nil {
		return nil, status.Error(codes.NotFound, "service account not found")
	}
	if err := checkServiceAccountRevision(&account, req.GetRevision()); err != nil {
		return nil, err
	}
	account.Disabled = disabled
	account.Revision++
	account.UpdatedBy = req.GetUpdatedBy()
	account.UpdatedAt = time.Now().UTC()
	if err := s.db.WithContext(ctx).Save(&account).Error; err != nil {
		return nil, grpcErr(err)
	}
	return s.serviceAccountToProto(ctx, &account)
}

// DeleteServiceAccount permanently soft-deletes the account: it sets the
// tombstone, marks it disabled, and zeros out both key slots (clearing hashes,
// salts, and prefixes) in one transaction, leaving no usable verifier. The
// account's identity, role history, and audit references are retained. Repeated
// delete is idempotent.
func (s *Server) DeleteServiceAccount(ctx context.Context, req *dbpb.DeleteServiceAccountRequest) (*dbpb.ServiceAccount, error) {
	if req.GetId() <= 0 {
		return nil, status.Error(codes.InvalidArgument, "id is required")
	}
	id, err := parseServiceAccountID(req.GetId())
	if err != nil {
		return nil, err
	}
	// Unscoped: the model embeds gorm.Model, whose DeletedAt makes GORM append
	// `deleted_at IS NULL` to every query. Delete must be idempotent (an
	// already-tombstoned account is returned unchanged), so the lookup has to
	// see tombstoned rows — the implicit soft-delete filter would hide them and
	// turn a repeated delete into a spurious NotFound.
	var account models.ServiceAccount
	if err := s.db.WithContext(ctx).Unscoped().Where("id = ?", id).First(&account).Error; err != nil {
		if errors.Is(err, gorm.ErrRecordNotFound) {
			return nil, status.Error(codes.NotFound, "service account not found")
		}
		return nil, grpcErr(err)
	}
	// Idempotent: an already-deleted account is returned unchanged.
	if account.DeletedAt != nil {
		return s.serviceAccountToProto(ctx, &account)
	}
	now := time.Now().UTC()
	if err := s.db.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		account.DeletedAt = &now
		account.Disabled = true
		account.Revision++
		account.UpdatedBy = req.GetUpdatedBy()
		account.UpdatedAt = now
		if err := tx.Save(&account).Error; err != nil {
			return err
		}
		// Zero out both key slots: clear the credential-bearing fields so no
		// usable verifier remains.
		return tx.Model(&models.ServiceAccountKey{}).
			Where("service_account_id = ?", id).
			Updates(map[string]any{
				"key_hash":   "",
				"key_prefix": "",
			}).Error
	}); err != nil {
		return nil, grpcErr(err)
	}
	return s.serviceAccountToProto(ctx, &account)
}

// RecordServiceAccountKeyAttempt atomically updates an account's key lockout
// state after the IdP has verified (or failed to verify) a presented key: on a
// success it resets the failure counter; on a miss it increments the counter
// and, at the configured maximum, locks the account out (for the configured
// duration, or permanently when it is zero) and resets the counter.
func (s *Server) RecordServiceAccountKeyAttempt(ctx context.Context, req *dbpb.RecordServiceAccountKeyAttemptRequest) (*dbpb.ServiceAccount, error) {
	if req.GetId() <= 0 {
		return nil, status.Error(codes.InvalidArgument, "id is required")
	}
	id, err := parseServiceAccountID(req.GetId())
	if err != nil {
		return nil, err
	}
	var account models.ServiceAccount
	if err := s.db.WithContext(ctx).Where("id = ?", id).First(&account).Error; err != nil {
		if errors.Is(err, gorm.ErrRecordNotFound) {
			return nil, status.Error(codes.NotFound, "service account not found")
		}
		return nil, grpcErr(err)
	}
	now := time.Now().UTC()
	if req.GetSuccess() {
		if account.KeyFailedCount != 0 {
			account.KeyFailedCount = 0
			account.UpdatedAt = now
			if err := s.db.WithContext(ctx).Save(&account).Error; err != nil {
				return nil, grpcErr(err)
			}
		}
		return s.serviceAccountToProto(ctx, &account)
	}
	// A miss: increment the failure counter and, at the configured maximum,
	// lock the account out (for the configured duration, or permanently when
	// it is zero) and reset the counter.
	maxFailures := int(req.GetMaxFailures())
	if maxFailures > 0 {
		account.KeyFailedCount++
		if account.KeyFailedCount >= maxFailures {
			if d := req.GetLockoutDuration().AsDuration(); d > 0 {
				account.KeyLockedUntil = now.Add(d)
			} else {
				account.KeyLockedUntil = saLockoutForever
			}
			account.KeyFailedCount = 0
		}
		account.UpdatedAt = now
		if err := s.db.WithContext(ctx).Save(&account).Error; err != nil {
			return nil, grpcErr(err)
		}
	}
	return s.serviceAccountToProto(ctx, &account)
}

// ResetServiceAccountLockout clears an account's key lockout state (the failed
// counter and the lockout instant). A missing account is NotFound.
func (s *Server) ResetServiceAccountLockout(ctx context.Context, req *dbpb.ResetServiceAccountLockoutRequest) (*emptypb.Empty, error) {
	if req.GetId() <= 0 {
		return nil, status.Error(codes.InvalidArgument, "id is required")
	}
	id, err := parseServiceAccountID(req.GetId())
	if err != nil {
		return nil, err
	}
	var account models.ServiceAccount
	if err := s.db.WithContext(ctx).Where("id = ?", id).First(&account).Error; err != nil {
		if errors.Is(err, gorm.ErrRecordNotFound) {
			return nil, status.Error(codes.NotFound, "service account not found")
		}
		return nil, grpcErr(err)
	}
	account.KeyFailedCount = 0
	account.KeyLockedUntil = time.Time{}
	account.UpdatedAt = time.Now().UTC()
	if err := s.db.WithContext(ctx).Save(&account).Error; err != nil {
		return nil, grpcErr(err)
	}
	return &emptypb.Empty{}, nil
}

// ---------------------------------------------------------------------------
// SCIM keys (F-28.2)
// ---------------------------------------------------------------------------

// scimPoolCap is the maximum number of NON-revoked SCIM keys at any time
// (F-28.2): the lookup stays tiny and operational sprawl stays sane.
const scimPoolCap = 5

// scimReinstateWindow is how long a revocation stays undoable (F-28.2):
// reinstate honours stamps younger than this; the prune sweep deletes rows
// older than it.
const scimReinstateWindow = 24 * time.Hour

// parseScimKeyID narrows a pool key's id to the database's numeric primary
// key. Zero is the proto3 "unset" sentinel and is rejected.
func parseScimKeyID(id int64) (uint, error) {
	if id <= 0 {
		return 0, status.Error(codes.InvalidArgument, "invalid scim key id")
	}
	return uint(id), nil
}

// scimKeyToProto renders a pool row as its wire form. The encoding (Hash) is
// OMITTED from listings and reads: it is validation material for the IdP
// (carried by the bundle) and is never meant for the UI. The bundle renderer
// (below) fills it in explicitly.
func scimKeyToProto(k *models.ScimKey) *dbpb.ScimKey {
	out := &dbpb.ScimKey{
		Id:          int64(k.ID),
		Prefix:      k.Prefix,
		Description: k.Description,
		CreatedBy:   k.CreatedBy,
		CreatedAt:   timestamppb.New(k.CreatedAt),
		UpdatedAt:   timestamppb.New(k.UpdatedAt),
	}
	if k.ExpiresAt != nil {
		out.ExpiresAt = timestamppb.New(*k.ExpiresAt)
	}
	if k.LastUsedAt != nil {
		out.LastUsedAt = timestamppb.New(*k.LastUsedAt)
	}
	if k.RevokedAt != nil {
		out.RevokedAt = timestamppb.New(*k.RevokedAt)
	}
	if k.MappingGroupID != nil {
		out.MappingGroupId = uint64(*k.MappingGroupID)
	}
	return out
}

// parseScimMappingGroupID narrows a mapping group's id to the database's
// numeric primary key. Zero is the proto3 "unset" sentinel and is rejected.
func parseScimMappingGroupID(id int64) (uint, error) {
	if id <= 0 {
		return 0, status.Error(codes.InvalidArgument, "invalid scim mapping group id")
	}
	return uint(id), nil
}

// scimMappingGroupToProto renders a mapping set (entries PRELOADED) as its
// wire form.
func scimMappingGroupToProto(g *models.ScimMappingGroup) *dbpb.ScimMappingGroup {
	out := &dbpb.ScimMappingGroup{
		Id:          int64(g.ID),
		Name:        g.Name,
		Description: g.Description,
		CreatedAt:   timestamppb.New(g.CreatedAt),
		UpdatedAt:   timestamppb.New(g.UpdatedAt),
	}
	// Regroup the stored (group, target) PAIRS into rules: one rule per
	// DISTINCT target, carrying every group name that maps to it. Pair
	// order is insertion order, so rules emerge in first-seen target
	// order — deterministic for a given stored set.
	byTarget := map[string][]string{}
	var order []string
	for _, e := range g.Entries {
		if _, ok := byTarget[e.Target]; !ok {
			order = append(order, e.Target)
		}
		byTarget[e.Target] = append(byTarget[e.Target], e.GroupName)
	}
	for _, target := range order {
		out.Entries = append(out.Entries, &dbpb.ScimMappingEntry{
			GroupNames: byTarget[target],
			Targets:    []string{target},
		})
	}
	return out
}

// loadScimMappingGroup loads a mapping set WITH its entries. A missing set
// is NotFound.
func (s *Server) loadScimMappingGroup(ctx context.Context, id int64) (*models.ScimMappingGroup, error) {
	num, err := parseScimMappingGroupID(id)
	if err != nil {
		return nil, err
	}
	var g models.ScimMappingGroup
	if err := s.db.WithContext(ctx).Preload("Entries").Where("id = ?", num).First(&g).Error; err != nil {
		if errors.Is(err, gorm.ErrRecordNotFound) {
			return nil, status.Error(codes.NotFound, "scim mapping group not found")
		}
		return nil, grpcErr(err)
	}
	return &g, nil
}

// validateScimMappingEntries checks a whole-set rule list: every rule
// needs at least one non-blank group name and one non-blank target, with
// no duplicate (group, target) pairs across the set (the unique index
// agrees; checked here for a friendly error). Empty lists are legal.
func validateScimMappingEntries(entries []*dbpb.ScimMappingEntry) error {
	seen := map[[2]string]bool{}
	for _, e := range entries {
		if len(e.GetGroupNames()) == 0 {
			return status.Error(codes.InvalidArgument, "mapping entry needs at least one group name")
		}
		if len(e.GetTargets()) == 0 {
			return status.Error(codes.InvalidArgument, "mapping entry needs at least one target")
		}
		for _, gn := range e.GetGroupNames() {
			if strings.TrimSpace(gn) == "" {
				return status.Error(codes.InvalidArgument, "mapping entry group name must be non-empty")
			}
		}
		for _, t := range e.GetTargets() {
			if strings.TrimSpace(t) == "" {
				return status.Error(codes.InvalidArgument, "mapping entry target must be non-empty")
			}
		}
		for _, gn := range e.GetGroupNames() {
			for _, t := range e.GetTargets() {
				if seen[[2]string{gn, t}] {
					return status.Errorf(codes.InvalidArgument, "duplicate mapping pair for group %q -> %q", gn, t)
				}
				seen[[2]string{gn, t}] = true
			}
		}
	}
	return nil
}

// persistScimMappingEntries replaces a set's entries wholesale inside tx:
// delete all, then insert the supplied list.
func persistScimMappingEntries(tx *gorm.DB, groupID uint, entries []*dbpb.ScimMappingEntry) error {
	// HARD delete (Unscoped): entries embed gorm.Model, so a plain Delete
	// would soft-delete and the surviving rows would still occupy the
	// (mapping_group_id, group_name) unique index on re-insert.
	if err := tx.Unscoped().Where("mapping_group_id = ?", groupID).Delete(&models.ScimMappingEntry{}).Error; err != nil {
		return err
	}
	// Expand each rule to its cartesian product of (group, target) pairs.
	for _, e := range entries {
		for _, gn := range e.GetGroupNames() {
			for _, t := range e.GetTargets() {
				row := &models.ScimMappingEntry{
					MappingGroupID: groupID,
					GroupName:      gn,
					Target:         t,
				}
				if err := tx.Create(row).Error; err != nil {
					return err
				}
			}
		}
	}
	return nil
}

// getScimKey loads a pool row by id. A missing (or pruned) row is NotFound.
func (s *Server) getScimKey(ctx context.Context, id int64) (*models.ScimKey, error) {
	num, err := parseScimKeyID(id)
	if err != nil {
		return nil, err
	}
	var k models.ScimKey
	if err := s.db.WithContext(ctx).Where("id = ?", num).First(&k).Error; err != nil {
		if errors.Is(err, gorm.ErrRecordNotFound) {
			return nil, status.Error(codes.NotFound, "scim key not found")
		}
		return nil, grpcErr(err)
	}
	return &k, nil
}

// CreateScimKey saves a new pool entry (the caller — the IdP — drew the
// plaintext and computed the Argon2ID encoding; the database stores the
// encoding opaquely and never sees the pepper or the plaintext). Creation is
// capped: when scimPoolCap non-revoked keys already exist it is
// AlreadyExists (the caller maps it to a conflict).
func (s *Server) CreateScimKey(ctx context.Context, req *dbpb.CreateScimKeyRequest) (*dbpb.ScimKey, error) {
	in := req.GetKey()
	if in == nil || in.GetHash() == "" || in.GetPrefix() == "" {
		return nil, status.Error(codes.InvalidArgument, "key.encoding and key.prefix are required")
	}
	var k models.ScimKey
	if err := s.db.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		// Cap check: at most scimPoolCap non-revoked keys at any time.
		var active int64
		if err := tx.Model(&models.ScimKey{}).Where("revoked_at IS NULL").Count(&active).Error; err != nil {
			return err
		}
		if active >= scimPoolCap {
			return status.Error(codes.AlreadyExists, "scim key pool is at capacity")
		}
		row := &models.ScimKey{
			Hash:        in.GetHash(),
			Prefix:      in.GetPrefix(),
			Description: in.GetDescription(),
			CreatedBy:   in.GetCreatedBy(),
		}
		if mg := in.GetMappingGroupId(); mg != 0 {
			var count int64
			if err := tx.Model(&models.ScimMappingGroup{}).Where("id = ?", mg).Count(&count).Error; err != nil {
				return err
			}
			if count == 0 {
				return status.Errorf(codes.NotFound, "scim mapping group not found: %d", mg)
			}
			num := uint(mg)
			row.MappingGroupID = &num
		}
		if ts := in.GetExpiresAt(); ts != nil {
			t := ts.AsTime()
			row.ExpiresAt = &t
		}
		if err := tx.Create(row).Error; err != nil {
			return err
		}
		k = *row
		return nil
	}); err != nil {
		return nil, grpcErr(err)
	}
	return scimKeyToProto(&k), nil
}

// GetScimKey returns one key INCLUDING a revoked-within-window row (so the
// admin API can distinguish "still reversible" from "gone"). A missing or
// pruned key is NotFound.
func (s *Server) GetScimKey(ctx context.Context, req *dbpb.GetScimKeyRequest) (*dbpb.ScimKey, error) {
	if req.GetId() <= 0 {
		return nil, status.Error(codes.InvalidArgument, "id is required")
	}
	k, err := s.getScimKey(ctx, req.GetId())
	if err != nil {
		return nil, err
	}
	return scimKeyToProto(k), nil
}

// ListScimKeys lists pool entries, newest first. Without include_revoked only
// the non-revoked (active) keys are returned.
func (s *Server) ListScimKeys(ctx context.Context, req *dbpb.ListScimKeysRequest) (*dbpb.ListScimKeysResponse, error) {
	q := s.db.WithContext(ctx).Order("id DESC")
	if !req.GetIncludeRevoked() {
		q = q.Where("revoked_at IS NULL")
	}
	var ks []models.ScimKey
	if err := q.Find(&ks).Error; err != nil {
		return nil, grpcErr(err)
	}
	out := &dbpb.ListScimKeysResponse{Keys: make([]*dbpb.ScimKey, 0, len(ks))}
	for i := range ks {
		out.Keys = append(out.Keys, scimKeyToProto(&ks[i]))
	}
	return out, nil
}

// UpdateScimKey edits a key's description and/or expiration (partial
// semantics: an omitted field is unchanged; an explicit clear removes the
// expiration). The identity columns (hash, prefix, created_at, created_by)
// are frozen — an edit cannot launder a key's provenance. Acts only on
// NON-revoked keys: a revoked key is Conflict (reinstate first).
func (s *Server) UpdateScimKey(ctx context.Context, req *dbpb.UpdateScimKeyRequest) (*dbpb.ScimKey, error) {
	if req.GetId() <= 0 {
		return nil, status.Error(codes.InvalidArgument, "id is required")
	}
	k, err := s.getScimKey(ctx, req.GetId())
	if err != nil {
		return nil, err
	}
	if k.RevokedAt != nil {
		return nil, status.Error(codes.FailedPrecondition, "scim key is revoked (reinstate it before editing)")
	}
	changes := map[string]interface{}{}
	if req.GetHasDescription() {
		changes["description"] = req.GetDescription()
	}
	if req.GetClearExpiresAt() {
		// Map-based UPDATE writes NULL unconditionally (a struct Save would
		// skip a zero/nil value).
		changes["expires_at"] = nil
	} else if req.GetHasExpiresAt() {
		t := req.GetExpiresAt().AsTime()
		changes["expires_at"] = t
	}
	if req.GetHasMappingGroupId() {
		if req.GetMappingGroupId() == 0 {
			changes["mapping_group_id"] = nil // detach: group names become role names
		} else {
			var count int64
			if err := s.db.WithContext(ctx).Model(&models.ScimMappingGroup{}).Where("id = ?", req.GetMappingGroupId()).Count(&count).Error; err != nil {
				return nil, grpcErr(err)
			}
			if count == 0 {
				return nil, status.Errorf(codes.NotFound, "scim mapping group not found: %d", req.GetMappingGroupId())
			}
			changes["mapping_group_id"] = uint(req.GetMappingGroupId())
		}
	}
	if len(changes) == 0 {
		return scimKeyToProto(k), nil
	}
	res := s.db.WithContext(ctx).Model(&models.ScimKey{}).Where("id = ?", k.ID).Updates(changes)
	if res.Error != nil {
		return nil, grpcErr(res.Error)
	}
	if res.RowsAffected == 0 {
		return nil, status.Error(codes.NotFound, "scim key not found")
	}
	refreshed, err := s.getScimKey(ctx, req.GetId())
	if err != nil {
		return nil, err
	}
	return scimKeyToProto(refreshed), nil
}

// RevokeScimKey stamps the revocation (validation stops immediately). It is a
// compare-and-set on revoked_at: a key that is already revoked (lost the race
// or doubly clicked) is Conflict; a pruned key is NotFound. Never a silent
// no-op dressed as success.
func (s *Server) RevokeScimKey(ctx context.Context, req *dbpb.RevokeScimKeyRequest) (*dbpb.ScimKey, error) {
	if req.GetId() <= 0 {
		return nil, status.Error(codes.InvalidArgument, "id is required")
	}
	num, err := parseScimKeyID(req.GetId())
	if err != nil {
		return nil, err
	}
	now := time.Now().UTC()
	res := s.db.WithContext(ctx).Model(&models.ScimKey{}).
		Where("id = ? AND revoked_at IS NULL", num).
		Updates(map[string]interface{}{"revoked_at": now})
	if res.Error != nil {
		return nil, grpcErr(res.Error)
	}
	if res.RowsAffected == 0 {
		// Distinguish "already revoked" (Conflict) from "gone" (NotFound):
		// the row may have been pruned, or the revocation raced ahead.
		if _, err := s.getScimKey(ctx, req.GetId()); err != nil {
			return nil, err
		}
		return nil, status.Error(codes.FailedPrecondition, "scim key is already revoked")
	}
	refreshed, err := s.getScimKey(ctx, req.GetId())
	if err != nil {
		return nil, err
	}
	return scimKeyToProto(refreshed), nil
}

// ReinstateScimKey recovers an accidental revocation: it clears the
// revocation stamp, permitted only while the stamp is younger than
// scimReinstateWindow
// (compare-and-set). A pruned row is NotFound; a too-old stamp is Conflict.
func (s *Server) ReinstateScimKey(ctx context.Context, req *dbpb.ReinstateScimKeyRequest) (*dbpb.ScimKey, error) {
	if req.GetId() <= 0 {
		return nil, status.Error(codes.InvalidArgument, "id is required")
	}
	cutoff := time.Now().UTC().Add(-scimReinstateWindow)
	num, err := parseScimKeyID(req.GetId())
	if err != nil {
		return nil, err
	}
	res := s.db.WithContext(ctx).Model(&models.ScimKey{}).
		Where("id = ? AND revoked_at IS NOT NULL AND revoked_at > ?", num, cutoff).
		Updates(map[string]interface{}{"revoked_at": nil})
	if res.Error != nil {
		return nil, grpcErr(res.Error)
	}
	if res.RowsAffected == 0 {
		if _, err := s.getScimKey(ctx, req.GetId()); err != nil {
			return nil, err
		}
		return nil, status.Error(codes.FailedPrecondition, "scim key's reinstate window has elapsed (it may be pruned)")
	}
	refreshed, err := s.getScimKey(ctx, req.GetId())
	if err != nil {
		return nil, err
	}
	return scimKeyToProto(refreshed), nil
}

// DeleteScimKey physically removes a key row outright (active or revoked).
// The row is returned as it was, so the caller can audit the prefix.
func (s *Server) DeleteScimKey(ctx context.Context, req *dbpb.DeleteScimKeyRequest) (*dbpb.ScimKey, error) {
	if req.GetId() <= 0 {
		return nil, status.Error(codes.InvalidArgument, "id is required")
	}
	num, err := parseScimKeyID(req.GetId())
	if err != nil {
		return nil, err
	}
	k, err := s.getScimKey(ctx, req.GetId())
	if err != nil {
		return nil, err
	}
	res := s.db.WithContext(ctx).Where("id = ?", num).Delete(&models.ScimKey{})
	if res.Error != nil {
		return nil, grpcErr(res.Error)
	}
	if res.RowsAffected == 0 {
		return nil, status.Error(codes.NotFound, "scim key not found")
	}
	return scimKeyToProto(k), nil
}

// BundleScimKeys pulls the VALIDATION MATERIAL: the non-revoked rows'
// (id, encoding, expires_at, last_used_at), at most scimPoolCap elements.
// The IdP memoizes it briefly and verifies the presented key against each
// encoding LOCALLY — the presented key never travels to the Database service.
// LEAKAGE OF THE BUNDLE IS HARMLESS: the encodings are openly storable and
// disclose nothing about any key (a stolen bundle + a stolen database yield
// material unforgeable offline without the IdP's pepper).
func (s *Server) BundleScimKeys(ctx context.Context, req *dbpb.BundleScimKeysRequest) (*dbpb.BundleScimKeysResponse, error) {
	var ks []models.ScimKey
	if err := s.db.WithContext(ctx).Where("revoked_at IS NULL").Order("id DESC").Find(&ks).Error; err != nil {
		return nil, grpcErr(err)
	}
	out := &dbpb.BundleScimKeysResponse{Keys: make([]*dbpb.ScimKey, 0, len(ks))}
	for i := range ks {
		entry := scimKeyToProto(&ks[i])
		entry.Hash = ks[i].Hash // validation material: the encoding travels HERE only.
		out.Keys = append(out.Keys, entry)
	}
	return out, nil
}

// MarkScimKeyUsed bumps a key's last_used_at on a successful validation,
// throttled: a bump closer than `throttle` to the previous one is a no-op
// (keep the table lean under continuous connector traffic). Best-effort —
// the IdP ignores failures.
func (s *Server) MarkScimKeyUsed(ctx context.Context, req *dbpb.MarkScimKeyUsedRequest) (*emptypb.Empty, error) {
	if req.GetId() <= 0 {
		return nil, status.Error(codes.InvalidArgument, "id is required")
	}
	throttle := req.GetThrottle().AsDuration()
	if throttle <= 0 {
		throttle = time.Minute
	}
	now := time.Now().UTC()
	windowStart := now.Add(-throttle)
	num, err := parseScimKeyID(req.GetId())
	if err != nil {
		return nil, err
	}
	res := s.db.WithContext(ctx).Model(&models.ScimKey{}).
		Where("id = ? AND (last_used_at IS NULL OR last_used_at < ?)", num, windowStart).
		Updates(map[string]interface{}{"last_used_at": now})
	if res.Error != nil {
		return nil, grpcErr(res.Error)
	}
	return &emptypb.Empty{}, nil
}

// PruneScimKeys physically deletes rows whose revocation stamp is OLDER THAN
// NOW − cutoff (the reinstate window elapsed). Called by the API's periodic
// sweep; the audit trail (F-15) retains the revocations, so deletion costs no
// accountability.
func (s *Server) PruneScimKeys(ctx context.Context, req *dbpb.PruneScimKeysRequest) (*dbpb.PruneScimKeysResponse, error) {
	cutoff := req.GetCutoff().AsDuration()
	if cutoff <= 0 {
		cutoff = scimReinstateWindow
	}
	horizon := time.Now().UTC().Add(-cutoff)
	res := s.db.WithContext(ctx).Where("revoked_at IS NOT NULL AND revoked_at < ?", horizon).Delete(&models.ScimKey{})
	if res.Error != nil {
		return nil, grpcErr(res.Error)
	}
	return &dbpb.PruneScimKeysResponse{Deleted: int32(res.RowsAffected)}, nil
}

// CreateScimMappingGroup creates a named group→role translation set. Names
// are unique (case-sensitive): a clash is AlreadyExists. Entries are
// validated as a whole set (non-blank, no duplicate group names).
func (s *Server) CreateScimMappingGroup(ctx context.Context, req *dbpb.CreateScimMappingGroupRequest) (*dbpb.ScimMappingGroup, error) {
	name := strings.TrimSpace(req.GetName())
	if name == "" {
		return nil, status.Error(codes.InvalidArgument, "name is required")
	}
	if err := validateScimMappingEntries(req.GetEntries()); err != nil {
		return nil, err
	}
	var g models.ScimMappingGroup
	err := s.db.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		row := &models.ScimMappingGroup{
			Name:        name,
			Description: req.GetDescription(),
		}
		if err := tx.Create(row).Error; err != nil {
			if isUniqueViolation(err) {
				return status.Errorf(codes.AlreadyExists, "scim mapping group %q already exists", name)
			}
			return err
		}
		if err := persistScimMappingEntries(tx, row.ID, req.GetEntries()); err != nil {
			return err
		}
		g = *row
		return nil
	})
	if err != nil {
		return nil, grpcErr(err)
	}
	loaded, err := s.loadScimMappingGroup(ctx, int64(g.ID))
	if err != nil {
		return nil, err
	}
	return scimMappingGroupToProto(loaded), nil
}

// GetScimMappingGroup returns one mapping set with its entries. Missing is
// NotFound.
func (s *Server) GetScimMappingGroup(ctx context.Context, req *dbpb.GetScimMappingGroupRequest) (*dbpb.ScimMappingGroup, error) {
	if req.GetId() <= 0 {
		return nil, status.Error(codes.InvalidArgument, "id is required")
	}
	g, err := s.loadScimMappingGroup(ctx, req.GetId())
	if err != nil {
		return nil, err
	}
	return scimMappingGroupToProto(g), nil
}

// ListScimMappingGroups lists all mapping sets, newest first.
func (s *Server) ListScimMappingGroups(ctx context.Context, _ *dbpb.ListScimMappingGroupsRequest) (*dbpb.ListScimMappingGroupsResponse, error) {
	var gs []models.ScimMappingGroup
	if err := s.db.WithContext(ctx).Preload("Entries").Order("id DESC").Find(&gs).Error; err != nil {
		return nil, grpcErr(err)
	}
	out := &dbpb.ListScimMappingGroupsResponse{Groups: make([]*dbpb.ScimMappingGroup, 0, len(gs))}
	for i := range gs {
		out.Groups = append(out.Groups, scimMappingGroupToProto(&gs[i]))
	}
	return out, nil
}

// UpdateScimMappingGroup replaces a set wholesale: the supplied entries
// BECOME the set (omitted entries vanish); name/description apply only
// when their has_* flags are true. Renaming onto an existing name is
// AlreadyExists.
func (s *Server) UpdateScimMappingGroup(ctx context.Context, req *dbpb.UpdateScimMappingGroupRequest) (*dbpb.ScimMappingGroup, error) {
	if req.GetId() <= 0 {
		return nil, status.Error(codes.InvalidArgument, "id is required")
	}
	if err := validateScimMappingEntries(req.GetEntries()); err != nil {
		return nil, err
	}
	num, err := parseScimMappingGroupID(req.GetId())
	if err != nil {
		return nil, err
	}
	err = s.db.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		var g models.ScimMappingGroup
		if err := tx.Where("id = ?", num).First(&g).Error; err != nil {
			if errors.Is(err, gorm.ErrRecordNotFound) {
				return status.Error(codes.NotFound, "scim mapping group not found")
			}
			return err
		}
		changes := map[string]interface{}{}
		if req.GetHasName() {
			name := strings.TrimSpace(req.GetName())
			if name == "" {
				return status.Error(codes.InvalidArgument, "name must be non-empty")
			}
			changes["name"] = name
		}
		if req.GetHasDescription() {
			changes["description"] = req.GetDescription()
		}
		if len(changes) > 0 {
			if res := tx.Model(&models.ScimMappingGroup{}).Where("id = ?", num).Updates(changes); res.Error != nil {
				if isUniqueViolation(res.Error) {
					return status.Errorf(codes.AlreadyExists, "scim mapping group %q already exists", changes["name"])
				}
				return res.Error
			}
		}
		return persistScimMappingEntries(tx, num, req.GetEntries())
	})
	if err != nil {
		return nil, grpcErr(err)
	}
	loaded, err := s.loadScimMappingGroup(ctx, req.GetId())
	if err != nil {
		return nil, err
	}
	return scimMappingGroupToProto(loaded), nil
}

// DeleteScimMappingGroup removes a set and its entries; keys attached to
// it are DETACHED (their mapping_group_id clears — group names become
// role names again). Missing is NotFound.
func (s *Server) DeleteScimMappingGroup(ctx context.Context, req *dbpb.DeleteScimMappingGroupRequest) (*dbpb.ScimMappingGroup, error) {
	if req.GetId() <= 0 {
		return nil, status.Error(codes.InvalidArgument, "id is required")
	}
	g, err := s.loadScimMappingGroup(ctx, req.GetId())
	if err != nil {
		return nil, err
	}
	err = s.db.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		if err := tx.Model(&models.ScimKey{}).Where("mapping_group_id = ?", g.ID).Update("mapping_group_id", nil).Error; err != nil {
			return err
		}
		if err := tx.Unscoped().Where("mapping_group_id = ?", g.ID).Delete(&models.ScimMappingEntry{}).Error; err != nil {
			return err
		}
		// HARD delete (Unscoped): a soft-deleted row would still occupy the
		// unique name index, so recreating the same name would clash.
		return tx.Unscoped().Where("id = ?", g.ID).Delete(&models.ScimMappingGroup{}).Error
	})
	if err != nil {
		return nil, grpcErr(err)
	}
	return scimMappingGroupToProto(g), nil
}

// ---------------------------------------------------------------------------
// Secrets (F-12)
// ---------------------------------------------------------------------------

// secretNonceName is the name of the single secret-nonce counter row. All API
// replicas share one key (from configuration), so they must share one nonce
// sequence to keep the AES-GCM (key, nonce) pairs unique.
const secretNonceName = "secret-nonce"

// NextSecretNonce returns the next value of the secret-nonce counter and
// atomically increments it (F-12). The counter is what keeps the AES-GCM
// nonces unique across every API replica: they all share one key from
// configuration, so they must share one nonce sequence, and a unique
// (key, nonce) pair is what makes AES-GCM safe. The counter is persisted here
// so it survives API restarts and is shared by all replicas.
//
// The increment and the read of the new value are a single atomic
// `UPDATE ... RETURNING value + 1` statement (supported by both SQLite and
// PostgreSQL), so two concurrent callers can never be handed the same value:
// the statement both bumps the counter and returns the value it bumped to.
func (s *Server) NextSecretNonce(ctx context.Context, _ *dbpb.NextSecretNonceRequest) (*dbpb.NextSecretNonceResponse, error) {
	var nonce int64
	var err error
	// Retry the whole transaction a few times: SQLite's busy_timeout waits
	// out most contention, but a saturated writer queue can still surface a
	// SQLITE_BUSY (observed in the e2e stack) — a fresh attempt grabs the
	// lock cleanly rather than failing the secret encryption.
	for attempt := 0; attempt < 4; attempt++ {
		if attempt > 0 {
			select {
			case <-ctx.Done():
				return nil, ctx.Err()
			case <-time.After(50 * time.Millisecond):
			}
		}
		err = s.db.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
			// Ensure the counter row exists (starting at 0). A race here is
			// harmless: the unique index on name means at most one of the
			// concurrent inserts wins, and the rest find the row already created.
			if err := tx.Where("name = ?", secretNonceName).
				FirstOrCreate(&models.SecretNonce{Name: secretNonceName, Value: 0}).Error; err != nil {
				return err
			}
			// Atomically bump the counter and read the value it bumped to, in one
			// statement. The returned value is the next nonce to use; the row is
			// left incremented so the next caller gets the following value.
			if err := tx.Raw(
				"UPDATE secret_nonces SET value = value + 1 WHERE name = ? RETURNING value",
				secretNonceName,
			).Scan(&nonce).Error; err != nil {
				return err
			}
			return nil
		})
		if err == nil {
			break
		}
	}
	if err != nil {
		return nil, grpcErr(err)
	}
	return &dbpb.NextSecretNonceResponse{Nonce: nonce}, nil
}

// ClaimStepOnce atomically claims the "run this step" slot for a step of a job
// that fans out to an agent group (F-01): the first target to claim
// (job id + step name + attempt) wins and runs the step; every other target
// that reaches the same step in the same attempt sees the slot already claimed
// and skips the step. A retry (F-04) is a new attempt, so it may claim again.
//
// The claim is a single atomic `FirstOrCreate` on the unique (job_id,
// step_name, attempt) index: at most one concurrent caller can create the row,
// so the dedup is correct across every API replica and agent process. The
// created flag (RowsAffected == 1) reports whether this call won the claim.
//
// ERROR SEMANTICS MATTER HERE, in BOTH directions:
//
//   - Losers of a simultaneous claim are EXPECTED (the other target won the
//     race and will run the step), so a lost race must surface as
//     claimed=false — never as an error. An error makes the executor treat
//     the step as FAILED instead of skipped, turning a healthy fan-out into a
//     spurious job failure (observed in the e2e suite: a loser racing the
//     winner over SQLite reported "database is locked (SQLITE_BUSY)" and the
//     job's failure_mode=all folded that into a job failure).
//   - Wins must be CERTAIN: only a FirstOrCreate that COMMITTED and reports
//     RowsAffected==1 certifies this caller as the holder. Inferring a win
//     from the slot row's ABSENCE is unsafe — two racers whose inserts both
//     rolled back on a lock each see "absent" and would both send (double
//     notification), which is worse than skipping.
//
// So when the atomic attempt errors, the slot row arbitrates: PRESENT,
// somebody else holds the claim (report the loss); ABSENT, nothing was
// recorded (retry, backed off, bounded by the request context). If the
// contest stays unsettled through the budget, the caller reports a
// consistent LOSS: at most one target may believe it holds the claim, and
// under-notification beats over-notification.
func (s *Server) ClaimStepOnce(ctx context.Context, req *dbpb.ClaimStepOnceRequest) (*dbpb.ClaimStepOnceResponse, error) {
	if req.GetJobId() == 0 {
		return nil, status.Error(codes.InvalidArgument, "job_id is required")
	}
	const maxAttempts = 5
	delay := 10 * time.Millisecond
	for attempt := 1; attempt <= maxAttempts; attempt++ {
		claimed, err := s.claimStepOnceTx(ctx, req)
		if err == nil {
			// Certain outcome: the attempt committed (win) or found the slot
			// already held (loss).
			return &dbpb.ClaimStepOnceResponse{Claimed: claimed}, nil
		}
		if ctx.Err() != nil {
			return nil, grpcErr(ctx.Err())
		}
		// The atomic attempt errored (typically a lock or a rolled-back unique
		// violation). Arbitrate against the slot row: a present row means
		// somebody's claim is recorded — this caller lost the race.
		exists, ferr := s.stepOnceExists(ctx, req)
		if ferr == nil && exists {
			return &dbpb.ClaimStepOnceResponse{Claimed: false}, nil
		}
		// Row absent (or the lookup itself contended): nothing was recorded,
		// so this attempt neither won nor lost — back off and try again.
		if attempt == maxAttempts {
			break
		}
		select {
		case <-ctx.Done():
			return nil, grpcErr(ctx.Err())
		case <-time.After(delay):
		}
		delay *= 2
	}
	// Unsettled through the whole budget: report a consistent loss (above).
	return &dbpb.ClaimStepOnceResponse{Claimed: false}, nil
}

// claimStepOnceTx performs one attempt of the atomic claim: a FirstOrCreate on
// the unique (job_id, step_name, attempt) index inside a transaction. It
// returns (claimed, nil) on a definite outcome and (false, err) when the
// attempt hit a database error (outcome undecided — the caller settles it).
func (s *Server) claimStepOnceTx(ctx context.Context, req *dbpb.ClaimStepOnceRequest) (bool, error) {
	claimed := false
	txErr := s.db.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		// FirstOrCreate is atomic against the unique index: the first caller
		// creates the row (RowsAffected == 1, it won the claim); a later
		// caller in the same attempt finds it already created (RowsAffected
		// == 0, it lost and should skip the step).
		result := tx.Where(&models.StepOnceClaim{
			JobID:    uint(req.GetJobId()),
			StepName: req.GetStepName(),
			Attempt:  int(req.GetAttempt()),
		}).FirstOrCreate(&models.StepOnceClaim{
			JobID:    uint(req.GetJobId()),
			StepName: req.GetStepName(),
			Attempt:  int(req.GetAttempt()),
		})
		if result.Error != nil {
			return result.Error
		}
		claimed = result.RowsAffected == 1
		return nil
	})
	if txErr != nil {
		return false, txErr
	}
	return claimed, nil
}

// stepOnceExists reports whether the once slot row exists RIGHT NOW. It is the
// authoritative arbiter for a claim attempt that errored: a present row means
// some target holds the claim (the caller must lose and skip the step); an
// absent row means the claim was never recorded (the caller may retry — and
// cannot have falsely announced a win, because announcing one requires the
// row to be absent WHILE nobody else created it, which the unique index makes
// impossible for two creators).
func (s *Server) stepOnceExists(ctx context.Context, req *dbpb.ClaimStepOnceRequest) (bool, error) {
	var n int64
	err := s.db.WithContext(ctx).
		Model(&models.StepOnceClaim{}).
		Where("job_id = ? AND step_name = ? AND attempt = ?",
			uint(req.GetJobId()), req.GetStepName(), int(req.GetAttempt())).
		Count(&n).Error
	return n > 0, err
}

// ---------------------------------------------------------------------------
// Event log (F-23, high availability)
// ---------------------------------------------------------------------------
//
// The event log is the shared, append-only coordination bus. The scheduler's
// background loops and the API publish state changes to it; every API pod
// tails it (TailEvents) and fans the events out to its local agents and UI
// clients. An event is a pointer, not the data: the payload is a small JSON
// object with just enough to handle the event, never the job spec, the log
// bytes, or a token.
//
// Each publish appends one event row. (The design calls for the state change
// and the event append to be a single transaction; the state changes here are
// performed by the caller through the existing conditional RPCs, and the
// event is appended immediately after. Because the log is a recent buffer and
// the database state is the source of truth, a consumer that misses an event
// resyncs from a state snapshot rather than depending on the log being
// perfectly transactional with the state.)

// defaultTailLimit bounds how many events TailEvents returns in one call when
// the caller does not specify a limit.
const defaultTailLimit = 1000

// defaultLeaseTTL is the lease's TTL backstop when the caller does not
// specify one: ownership lapses this long after the last renewal even if the
// holder is still heartbeating.
const defaultLeaseTTL = 10 * time.Second

// defaultLeaseHeartbeatTTL is the liveness window when the caller does not
// specify one: a replica may take over the lease once the holder's last
// heartbeat is older than this, even if the TTL backstop has not lapsed.
const defaultLeaseHeartbeatTTL = 30 * time.Second

// agentAliveThreshold is how recent an agent's last_seen_at must be for it to
// be considered alive. An agent that has not heartbeated within this window is
// considered dead and is dropped from a job's step barrier (its missing step
// completion does not block the job). The agent heartbeats every ~10s, so the
// threshold is a few missed heartbeats. It mirrors the scheduler's
// agentAliveThreshold so the step barrier and the job-status loop agree on
// which agents are alive. It is a variable (not a constant) so tests can
// shorten it.
var agentAliveThreshold = 30 * time.Second

// appendEvent inserts a single event row and returns its id. agentGroup and
// environment are the group- and environment-scoped routing hints (F-17); both
// are empty for events that are not scoped to a group or environment.
func (s *Server) appendEvent(ctx context.Context, name, agentGroup, environment string, payload any) (int64, error) {
	data, err := json.Marshal(payload)
	if err != nil {
		return 0, fmt.Errorf("database: marshal event payload: %w", err)
	}
	event := &models.Event{
		Name:        name,
		AgentGroup:  agentGroup,
		Environment: environment,
		Payload:     string(data),
	}
	if err := s.db.WithContext(ctx).Create(event).Error; err != nil {
		return 0, grpcErr(err)
	}
	return int64(event.ID), nil
}

// PublishAssignment appends an "assignment" event for a job (a nudge: the
// payload carries only the job id and target group, not the spec or token).
func (s *Server) PublishAssignment(ctx context.Context, req *dbpb.PublishAssignmentRequest) (*dbpb.PublishEventResponse, error) {
	if req.GetJobId() == 0 {
		return nil, status.Error(codes.InvalidArgument, "job_id is required")
	}
	id, err := s.appendEvent(ctx, "assignment", req.GetTargetGroup(), req.GetEnvironment(), map[string]any{
		"job_id": req.GetJobId(),
	})
	if err != nil {
		return nil, err
	}
	return &dbpb.PublishEventResponse{Id: id}, nil
}

// PublishCancel appends a "cancel" event for a job.
func (s *Server) PublishCancel(ctx context.Context, req *dbpb.PublishCancelRequest) (*dbpb.PublishEventResponse, error) {
	if req.GetJobId() == 0 {
		return nil, status.Error(codes.InvalidArgument, "job_id is required")
	}
	id, err := s.appendEvent(ctx, "cancel", "", "", map[string]any{"job_id": req.GetJobId()})
	if err != nil {
		return nil, err
	}
	return &dbpb.PublishEventResponse{Id: id}, nil
}

// PublishJobStatus appends a "job_status" event for a job's status change.
func (s *Server) PublishJobStatus(ctx context.Context, req *dbpb.PublishJobStatusRequest) (*dbpb.PublishEventResponse, error) {
	if req.GetJobId() == 0 {
		return nil, status.Error(codes.InvalidArgument, "job_id is required")
	}
	if req.GetStatus() == dbpb.JobStatus_JOB_STATUS_UNSPECIFIED {
		return nil, status.Error(codes.InvalidArgument, "status is required")
	}
	id, err := s.appendEvent(ctx, "job_status", "", "", map[string]any{
		"job_id":       req.GetJobId(),
		"status":       jobStatusName(req.GetStatus()),
		"attempt":      req.GetAttempt(),
		"max_attempts": req.GetMaxAttempts(),
	})
	if err != nil {
		return nil, err
	}
	return &dbpb.PublishEventResponse{Id: id}, nil
}

// PublishRunStatus appends a "run_status" event for a run's status change.
func (s *Server) PublishRunStatus(ctx context.Context, req *dbpb.PublishRunStatusRequest) (*dbpb.PublishEventResponse, error) {
	if req.GetRunId() == 0 {
		return nil, status.Error(codes.InvalidArgument, "run_id is required")
	}
	if req.GetStatus() == dbpb.RunStatus_RUN_STATUS_UNSPECIFIED {
		return nil, status.Error(codes.InvalidArgument, "status is required")
	}
	id, err := s.appendEvent(ctx, "run_status", "", "", map[string]any{
		"run_id": req.GetRunId(),
		"status": runStatusName(req.GetStatus()),
	})
	if err != nil {
		return nil, err
	}
	return &dbpb.PublishEventResponse{Id: id}, nil
}

// PublishAgentEvent appends a "agent" event for an agent lifecycle change.
func (s *Server) PublishAgentEvent(ctx context.Context, req *dbpb.PublishAgentEventRequest) (*dbpb.PublishEventResponse, error) {
	if req.GetName() == "" {
		return nil, status.Error(codes.InvalidArgument, "name is required")
	}
	id, err := s.appendEvent(ctx, "agent", req.GetGroup(), "", map[string]any{
		"name":   req.GetName(),
		"action": req.GetAction(),
	})
	if err != nil {
		return nil, err
	}
	return &dbpb.PublishEventResponse{Id: id}, nil
}

// PublishLogUpdated appends a "job_log_updated" event: a pointer that says a
// job's log has grown to a given size. The log bytes live in the artifacts
// store, never in the event log; a consumer range-reads the delta.
func (s *Server) PublishLogUpdated(ctx context.Context, req *dbpb.PublishLogUpdatedRequest) (*dbpb.PublishEventResponse, error) {
	if req.GetJobId() == 0 {
		return nil, status.Error(codes.InvalidArgument, "job_id is required")
	}
	id, err := s.appendEvent(ctx, "job_log_updated", "", "", map[string]any{
		"job_id":    req.GetJobId(),
		"log":       req.GetLog(),
		"step_name": req.GetStepName(),
		"stream":    req.GetStream(),
		"size":      req.GetSize(),
		"agent":     req.GetAgent(),
	})
	if err != nil {
		return nil, err
	}
	return &dbpb.PublishEventResponse{Id: id}, nil
}

// TailEvents returns the events with id greater than cursor, in id order, up
// to limit. This is how an API pod tails the log: it keeps a per-pod cursor,
// fetches the new events, fans them out, and advances the cursor.
func (s *Server) TailEvents(ctx context.Context, req *dbpb.TailEventsRequest) (*dbpb.TailEventsResponse, error) {
	limit := int(req.GetLimit())
	if limit <= 0 {
		limit = defaultTailLimit
	}
	var events []models.Event
	err := s.db.WithContext(ctx).
		Model(&models.Event{}).
		Where("id > ?", req.GetCursor()).
		Order("id").
		Limit(limit).
		Find(&events).Error
	if err != nil {
		return nil, grpcErr(err)
	}
	response := &dbpb.TailEventsResponse{Cursor: req.GetCursor()}
	for i := range events {
		response.Events = append(response.Events, toProtoEvent(&events[i]))
		response.Cursor = int64(events[i].ID)
	}
	// head is the log's high-water mark (the newest event's id), so a consumer
	// can compute its lag (head - cursor) for the event-log-lag metric (F-20).
	// A failure to read it leaves head at 0 (the consumer treats that as "no
	// lag information" and does not update its gauge).
	var head int64
	if err := s.db.WithContext(ctx).Model(&models.Event{}).Select("COALESCE(MAX(id), 0)").Scan(&head).Error; err == nil {
		response.Head = head
	}
	return response, nil
}

// AcquireLease acquires the named lease for the caller, or re-acquires it if
// the caller already holds it (a renewal, which also refreshes the
// heartbeat). It succeeds if the lease is free, its TTL backstop has lapsed,
// its heartbeat is stale, or it is already held by the caller; it fails if
// another replica holds a live lease.
//
// Ownership and liveness are decoupled: the long TTL backstop keeps the
// holder's ownership stable across transient blips, while the short heartbeat
// window lets a follower take over quickly once the holder stops heartbeating
// (a restarted or wedged leader). The acquire-or-renew is a portable
// compare-and-swap that is safe on both SQLite and PostgreSQL:
//
//  1. A conditional UPDATE claims the row if it is held by the caller, or is
//     held by someone else whose TTL backstop has lapsed or whose heartbeat
//     is stale. It is a single atomic statement, so two replicas racing for a
//     stale lease cannot both match it.
//  2. If the update matched nothing, the row is either absent or held by
//     someone else with a live lease. The caller tries to INSERT; the unique
//     constraint on name means at most one racing inserter wins, and a loser
//     reports that it did not acquire.
func (s *Server) AcquireLease(ctx context.Context, req *dbpb.AcquireLeaseRequest) (*dbpb.AcquireLeaseResponse, error) {
	if req.GetName() == "" {
		return nil, status.Error(codes.InvalidArgument, "name is required")
	}
	if req.GetHolder() == "" {
		return nil, status.Error(codes.InvalidArgument, "holder is required")
	}
	ttl := req.GetTtl().AsDuration()
	if ttl <= 0 {
		ttl = defaultLeaseTTL
	}
	heartbeatTTL := req.GetHeartbeatTtl().AsDuration()
	if heartbeatTTL <= 0 {
		heartbeatTTL = defaultLeaseHeartbeatTTL
	}
	now := time.Now().UTC()
	expires := now.Add(ttl)
	// A lease held by another replica is stale (and thus take-over-able) when
	// its TTL backstop has lapsed or its last heartbeat is older than the
	// heartbeat window.
	heartbeatCutoff := now.Add(-heartbeatTTL)
	db := s.db.WithContext(ctx)

	// Step 1: claim the row if it is ours, or held by someone else whose TTL
	// backstop has lapsed or whose heartbeat is stale.
	result := db.Model(&models.Lease{}).
		Where("name = ? AND (holder = ? OR expires_at < ? OR last_heartbeat < ?)",
			req.GetName(), req.GetHolder(), now, heartbeatCutoff).
		Updates(map[string]interface{}{
			"holder":         req.GetHolder(),
			"expires_at":     expires,
			"last_heartbeat": now,
		})
	if result.Error != nil {
		return nil, grpcErr(result.Error)
	}
	if result.RowsAffected > 0 {
		return &dbpb.AcquireLeaseResponse{Acquired: true}, nil
	}

	// Step 2: the row is absent or held by someone else with a live lease.
	// Try to insert; a racing inserter loses the unique constraint and reports
	// that it did not acquire.
	if err := db.Create(&models.Lease{Name: req.GetName(), Holder: req.GetHolder(), ExpiresAt: expires, LastHeartbeat: now}).Error; err != nil {
		if isUniqueViolation(err) {
			return &dbpb.AcquireLeaseResponse{Acquired: false}, nil
		}
		return nil, grpcErr(err)
	}
	return &dbpb.AcquireLeaseResponse{Acquired: true}, nil
}

// GetLease returns the current state of the named lease (holder, TTL expiry,
// and last heartbeat) so followers and observers can watch the leader's
// liveness. A lease that has never been acquired is NotFound.
func (s *Server) GetLease(ctx context.Context, req *dbpb.GetLeaseRequest) (*dbpb.Lease, error) {
	if req.GetName() == "" {
		return nil, status.Error(codes.InvalidArgument, "name is required")
	}
	var lease models.Lease
	if err := s.db.WithContext(ctx).Where("name = ?", req.GetName()).First(&lease).Error; err != nil {
		return nil, grpcErr(err)
	}
	return &dbpb.Lease{
		Name:          lease.Name,
		Holder:        lease.Holder,
		ExpiresAt:     timestamppb.New(lease.ExpiresAt),
		LastHeartbeat: timestamppb.New(lease.LastHeartbeat),
	}, nil
}

// ReleaseLease releases the named lease if the caller holds it. Releasing a
// lease the caller does not hold is a no-op, so a replica that has already
// lost the lease can still call this on shutdown without error. The row is
// hard-deleted (Unscoped) so the lease's name is freed and another replica
// can re-acquire it: a soft delete would leave the row occupying the unique
// name index and block the next acquire's insert.
func (s *Server) ReleaseLease(ctx context.Context, req *dbpb.ReleaseLeaseRequest) (*emptypb.Empty, error) {
	if req.GetName() == "" {
		return nil, status.Error(codes.InvalidArgument, "name is required")
	}
	if req.GetHolder() == "" {
		return nil, status.Error(codes.InvalidArgument, "holder is required")
	}
	result := s.db.WithContext(ctx).
		Unscoped().
		Where("name = ? AND holder = ?", req.GetName(), req.GetHolder()).
		Delete(&models.Lease{})
	if result.Error != nil {
		return nil, grpcErr(result.Error)
	}
	return &emptypb.Empty{}, nil
}

// isUniqueViolation reports whether err is a unique-constraint violation from
// either supported backend.
func isUniqueViolation(err error) bool {
	if err == nil {
		return false
	}
	msg := err.Error()
	return strings.Contains(msg, "UNIQUE constraint failed") ||
		strings.Contains(msg, "duplicate key value")
}

// toProtoEvent converts a model Event into a proto Event.
func toProtoEvent(event *models.Event) *dbpb.Event {
	return &dbpb.Event{
		Id:          int64(event.ID),
		Name:        event.Name,
		AgentGroup:  event.AgentGroup,
		Payload:     event.Payload,
		CreatedAt:   timestamppb.New(event.CreatedAt),
		Environment: event.Environment,
	}
}

// ---------------------------------------------------------------------------
// Conversions and helpers
// ---------------------------------------------------------------------------

// validateJobDAG checks a set of job definitions (F-08) for a well-formed DAG
// over the jobs that participate in it (those with a non-empty key). A job
// with a key must have a unique key, and its needs must reference keys that
// are present; the keyed subgraph must have no cycle. A job with no key is
// not part of the needs-based DAG and is ignored — except that a job that
// declares needs must have a key (its needs reference other jobs by key, so a
// keyless job could never be referenced). It returns a descriptive error
// naming the offending jobs, or nil when the graph is valid.
func validateJobDAG(defs []*dbpb.JobDefinition) error {
	keyed := make(map[string]*dbpb.JobDefinition, len(defs))
	for _, def := range defs {
		if def.GetKey() == "" {
			if len(def.GetNeeds()) > 0 {
				return fmt.Errorf("job %q declares needs but has no key", def.GetName())
			}
			continue
		}
		if _, dup := keyed[def.GetKey()]; dup {
			return fmt.Errorf("duplicate job key %q", def.GetKey())
		}
		keyed[def.GetKey()] = def
	}
	indeg := make(map[string]int, len(keyed))
	adj := make(map[string][]string, len(keyed))
	for key := range keyed {
		indeg[key] = 0
	}
	for key, def := range keyed {
		for _, need := range def.GetNeeds() {
			if _, ok := keyed[need]; !ok {
				return fmt.Errorf("job %q depends on unknown key %q", key, need)
			}
			indeg[key]++
			adj[need] = append(adj[need], key)
		}
	}
	// Kahn's algorithm: a cycle leaves at least one node with a non-zero
	// in-degree, so the number of nodes drained is less than the total.
	queue := make([]string, 0, len(keyed))
	for key, d := range indeg {
		if d == 0 {
			queue = append(queue, key)
		}
	}
	processed := 0
	for len(queue) > 0 {
		key := queue[0]
		queue = queue[1:]
		processed++
		for _, next := range adj[key] {
			indeg[next]--
			if indeg[next] == 0 {
				queue = append(queue, next)
			}
		}
	}
	if processed != len(keyed) {
		cycle := make([]string, 0, len(keyed)-processed)
		for key, d := range indeg {
			if d > 0 {
				cycle = append(cycle, key)
			}
		}
		return fmt.Errorf("job dependencies contain a cycle involving: %v", cycle)
	}
	return nil
}

// validateTriggers checks a set of trigger definitions (F-09) for well-formed
// triggers: names are non-empty and unique within the pipeline, and each
// trigger carries the fields its kind requires (a cron trigger a cron
// expression that parses, an event trigger a watched pipeline and status). A
// webhook trigger's secret is optional: when set it is enforced on the
// webhook endpoint, when empty the trigger is open. It returns a descriptive
// error naming the offending trigger, or nil when the set is valid.
func validateTriggers(triggers []*dbpb.Trigger) error {
	seen := make(map[string]struct{}, len(triggers))
	for _, trigger := range triggers {
		name := trigger.GetName()
		if name == "" {
			return fmt.Errorf("trigger has an empty name")
		}
		if _, dup := seen[name]; dup {
			return fmt.Errorf("duplicate trigger name %q", name)
		}
		seen[name] = struct{}{}
		switch trigger.GetType() {
		case dbpb.TriggerType_TRIGGER_TYPE_UNSPECIFIED:
			return fmt.Errorf("trigger %q has no type", name)
		case dbpb.TriggerType_TRIGGER_TYPE_CRON:
			if trigger.GetCron() == "" {
				return fmt.Errorf("cron trigger %q has no cron expression", name)
			}
			if _, err := cron.ParseStandard(trigger.GetCron()); err != nil {
				return fmt.Errorf("cron trigger %q has an invalid cron expression %q: %v", name, trigger.GetCron(), err)
			}
		case dbpb.TriggerType_TRIGGER_TYPE_WEBHOOK:
			// A webhook trigger's secret is optional: when set it is enforced
			// on the webhook endpoint, when empty the trigger is open (any
			// POST starts a run). Its OIDC issuer and claims are also
			// optional: when the issuer is set the API verifies the caller's
			// Bearer token against it and matches its claims against
			// oidc_claims (a value of "*" is a wildcard).
			for claim := range trigger.GetOidcClaims() {
				if claim == "" {
					return fmt.Errorf("webhook trigger %q has an oidc_claims entry with an empty claim name", name)
				}
			}
		case dbpb.TriggerType_TRIGGER_TYPE_EVENT:
			if trigger.GetEventPipeline() == "" {
				return fmt.Errorf("event trigger %q has no event_pipeline", name)
			}
			if trigger.GetEventStatus() == dbpb.RunStatus_RUN_STATUS_UNSPECIFIED {
				return fmt.Errorf("event trigger %q has no event_status", name)
			}
		default:
			return fmt.Errorf("trigger %q has unknown type %v", name, trigger.GetType())
		}
	}
	return nil
}

// triggersFromProto converts a list of proto triggers into the model's
// triggers (F-09). An empty list yields nil, so an update with no triggers
// leaves the pipeline's triggers unchanged.
func triggersFromProto(triggers []*dbpb.Trigger) []models.Trigger {
	if len(triggers) == 0 {
		return nil
	}
	out := make([]models.Trigger, 0, len(triggers))
	for _, trigger := range triggers {
		var eventStatus models.RunStatus
		if trigger.GetEventStatus() != dbpb.RunStatus_RUN_STATUS_UNSPECIFIED {
			eventStatus, _ = runStatusFromProto(trigger.GetEventStatus())
		}
		out = append(out, models.Trigger{
			Name:          trigger.GetName(),
			Type:          triggerTypeFromProto(trigger.GetType()),
			Cron:          trigger.GetCron(),
			Secret:        trigger.GetSecret(),
			EventPipeline: trigger.GetEventPipeline(),
			EventStatus:   eventStatus,
			Params:        trigger.GetParams(),
			OIDCIssuer:    trigger.GetOidcIssuer(),
			OIDCClaims:    trigger.GetOidcClaims(),
		})
	}
	return out
}

// triggersToProto converts the model's triggers into a list of proto triggers
// (F-09). An empty slice yields nil.
func triggersToProto(triggers []models.Trigger) []*dbpb.Trigger {
	if len(triggers) == 0 {
		return nil
	}
	out := make([]*dbpb.Trigger, 0, len(triggers))
	for i := range triggers {
		out = append(out, &dbpb.Trigger{
			Name:          triggers[i].Name,
			Type:          triggerTypeToProto(triggers[i].Type),
			Cron:          triggers[i].Cron,
			Secret:        triggers[i].Secret,
			EventPipeline: triggers[i].EventPipeline,
			EventStatus:   runStatusToProto(triggers[i].EventStatus),
			Params:        triggers[i].Params,
			OidcIssuer:    triggers[i].OIDCIssuer,
			OidcClaims:    triggers[i].OIDCClaims,
		})
	}
	return out
}

// triggerTypeFromProto converts a proto TriggerType to the model's
// TriggerType (F-09).
func triggerTypeFromProto(t dbpb.TriggerType) models.TriggerType {
	switch t {
	case dbpb.TriggerType_TRIGGER_TYPE_CRON:
		return models.TriggerTypeCron
	case dbpb.TriggerType_TRIGGER_TYPE_WEBHOOK:
		return models.TriggerTypeWebhook
	case dbpb.TriggerType_TRIGGER_TYPE_EVENT:
		return models.TriggerTypeEvent
	default:
		return ""
	}
}

// triggerTypeToProto converts the model's TriggerType to a proto TriggerType
// (F-09).
func triggerTypeToProto(t models.TriggerType) dbpb.TriggerType {
	switch t {
	case models.TriggerTypeCron:
		return dbpb.TriggerType_TRIGGER_TYPE_CRON
	case models.TriggerTypeWebhook:
		return dbpb.TriggerType_TRIGGER_TYPE_WEBHOOK
	case models.TriggerTypeEvent:
		return dbpb.TriggerType_TRIGGER_TYPE_EVENT
	default:
		return dbpb.TriggerType_TRIGGER_TYPE_UNSPECIFIED
	}
}

// validateParams checks a set of parameter declarations (F-10) for
// well-formed parameters: names are non-empty and unique within the pipeline.
// A parameter's default is optional (an empty default means the parameter has
// no default). It returns a descriptive error naming the offending parameter,
// or nil when the set is valid.
func validateParams(params []*dbpb.Parameter) error {
	seen := make(map[string]struct{}, len(params))
	for _, param := range params {
		name := param.GetName()
		if name == "" {
			return fmt.Errorf("parameter has an empty name")
		}
		if _, dup := seen[name]; dup {
			return fmt.Errorf("duplicate parameter name %q", name)
		}
		seen[name] = struct{}{}
	}
	return nil
}

// pipelineParamsFromProto converts a list of proto parameter declarations into
// the model's parameters (F-10). An empty list yields nil, so an update with
// no params leaves the pipeline's parameters unchanged.
func pipelineParamsFromProto(params []*dbpb.Parameter) []models.Parameter {
	if len(params) == 0 {
		return nil
	}
	out := make([]models.Parameter, 0, len(params))
	for _, param := range params {
		out = append(out, models.Parameter{
			Name:        param.GetName(),
			Default:     param.GetDefault(),
			Description: param.GetDescription(),
		})
	}
	return out
}

// pipelineParamsToProto converts the model's parameter declarations into a
// list of proto parameters (F-10). An empty slice yields nil.
func pipelineParamsToProto(params []models.Parameter) []*dbpb.Parameter {
	if len(params) == 0 {
		return nil
	}
	out := make([]*dbpb.Parameter, 0, len(params))
	for i := range params {
		out = append(out, &dbpb.Parameter{
			Name:        params[i].Name,
			Default:     params[i].Default,
			Description: params[i].Description,
		})
	}
	return out
}

// runParamsFor merges a run's supplied parameter values over a pipeline's
// parameter declarations (F-10): a parameter not supplied falls back to its
// default, and a parameter with no supplied value and no default is omitted
// (so a spec field that references it fails to interpolate, rather than
// silently rendering to an empty string). It returns nil when the result is
// empty.
func runParamsFor(params []models.Parameter, supplied map[string]string) map[string]string {
	if len(params) == 0 {
		return nil
	}
	out := make(map[string]string, len(params))
	for _, param := range params {
		if value, ok := supplied[param.Name]; ok {
			out[param.Name] = value
			continue
		}
		if param.Default != "" {
			out[param.Name] = param.Default
		}
	}
	if len(out) == 0 {
		return nil
	}
	return out
}

// validateSecrets checks a set of secret declarations (F-12) for well-formed
// secrets: names are non-empty and unique within the pipeline. The encrypted
// value is opaque to the database service (the API encrypted the plaintext
// before calling), so it is not validated here. It returns a descriptive error
// naming the offending secret, or nil when the set is valid.
func validateSecrets(secrets []*dbpb.Secret) error {
	seen := make(map[string]struct{}, len(secrets))
	for _, secret := range secrets {
		name := secret.GetName()
		if name == "" {
			return fmt.Errorf("secret has an empty name")
		}
		if _, dup := seen[name]; dup {
			return fmt.Errorf("duplicate secret name %q", name)
		}
		seen[name] = struct{}{}
	}
	return nil
}

// secretsFromProto converts a list of proto secrets into the model's secrets
// (F-12). An empty list yields nil, so an update with no secrets leaves the
// pipeline's secrets unchanged.
func secretsFromProto(secrets []*dbpb.Secret) []models.Secret {
	if len(secrets) == 0 {
		return nil
	}
	out := make([]models.Secret, 0, len(secrets))
	for _, secret := range secrets {
		out = append(out, models.Secret{
			Name:      secret.GetName(),
			Encrypted: secret.GetEncrypted(),
		})
	}
	return out
}

// secretsToProto converts the model's secrets into a list of proto secrets
// (F-12). An empty slice yields nil.
func secretsToProto(secrets []models.Secret) []*dbpb.Secret {
	if len(secrets) == 0 {
		return nil
	}
	out := make([]*dbpb.Secret, 0, len(secrets))
	for i := range secrets {
		out = append(out, &dbpb.Secret{
			Name:      secrets[i].Name,
			Encrypted: secrets[i].Encrypted,
		})
	}
	return out
}

// variableShapeFromProto converts a proto variable shape into the model's
// shape (F-21.1.3).
func variableShapeFromProto(shape dbpb.VariableShape) models.VariableShape {
	switch shape {
	case dbpb.VariableShape_VARIABLE_ENCRYPTED:
		return models.VariableEncrypted
	case dbpb.VariableShape_VARIABLE_SECRET_SOURCE:
		return models.VariableSecretSource
	default:
		return models.VariablePlain
	}
}

// variableShapeToProto converts the model's variable shape into its proto form
// (F-21.1.3).
func variableShapeToProto(shape models.VariableShape) dbpb.VariableShape {
	switch shape {
	case models.VariableEncrypted:
		return dbpb.VariableShape_VARIABLE_ENCRYPTED
	case models.VariableSecretSource:
		return dbpb.VariableShape_VARIABLE_SECRET_SOURCE
	default:
		return dbpb.VariableShape_VARIABLE_PLAIN
	}
}

// variableFromProto converts a proto variable into the model's variable
// (F-21.1.3).
func variableFromProto(v *dbpb.Variable) models.Variable {
	return models.Variable{
		Name:         v.GetName(),
		Shape:        variableShapeFromProto(v.GetShape()),
		Plain:        v.GetPlain(),
		Encrypted:    v.GetEncrypted(),
		SecretSource: v.GetSecretSource(),
		Key:          v.GetKey(),
	}
}

// variableToProto converts the model's variable into its proto form
// (F-21.1.3).
func variableToProto(v models.Variable) *dbpb.Variable {
	return &dbpb.Variable{
		Name:         v.Name,
		Shape:        variableShapeToProto(v.Shape),
		Plain:        v.Plain,
		Encrypted:    v.Encrypted,
		SecretSource: v.SecretSource,
		Key:          v.Key,
	}
}

// variablesFromProto converts a list of proto variables into the model's
// variables (F-21.1.3). An empty list yields nil.
func variablesFromProto(vars []*dbpb.Variable) []models.Variable {
	if len(vars) == 0 {
		return nil
	}
	out := make([]models.Variable, 0, len(vars))
	for _, v := range vars {
		out = append(out, variableFromProto(v))
	}
	return out
}

// variablesToProto converts the model's variables into a list of proto
// variables (F-21.1.3). An empty slice yields nil.
func variablesToProto(vars []models.Variable) []*dbpb.Variable {
	if len(vars) == 0 {
		return nil
	}
	out := make([]*dbpb.Variable, 0, len(vars))
	for i := range vars {
		out = append(out, variableToProto(vars[i]))
	}
	return out
}

// variableSetFromProto converts a proto variable set into the model's variable
// set (F-21.1.3).
func variableSetFromProto(s *dbpb.VariableSet) models.VariableSet {
	return models.VariableSet{
		Name:         s.GetName(),
		Variables:    variablesFromProto(s.GetVariables()),
		VaultImports: vaultImportsFromProto(s.GetVaultImports()),
	}
}

// variableSetToProto converts the model's variable set into its proto form
// (F-21.1.3).
func variableSetToProto(s models.VariableSet) *dbpb.VariableSet {
	return &dbpb.VariableSet{
		Name:         s.Name,
		Variables:    variablesToProto(s.Variables),
		VaultImports: vaultImportsToProto(s.VaultImports),
	}
}

// vaultImportFromProto converts a proto vault import into the model's vault
// import (F-21.4).
func vaultImportFromProto(v *dbpb.VaultImport) models.VaultImport {
	return models.VaultImport{
		Source: v.GetSource(),
		Keys:   v.GetKeys(),
	}
}

// vaultImportToProto converts the model's vault import into its proto form
// (F-21.4).
func vaultImportToProto(v models.VaultImport) *dbpb.VaultImport {
	return &dbpb.VaultImport{
		Source: v.Source,
		Keys:   v.Keys,
	}
}

// vaultImportsFromProto converts a list of proto vault imports into the
// model's vault imports (F-21.4). An empty list yields nil.
func vaultImportsFromProto(vs []*dbpb.VaultImport) []models.VaultImport {
	if len(vs) == 0 {
		return nil
	}
	out := make([]models.VaultImport, 0, len(vs))
	for _, v := range vs {
		out = append(out, vaultImportFromProto(v))
	}
	return out
}

// vaultImportsToProto converts the model's vault imports into a list of proto
// vault imports (F-21.4). An empty slice yields nil.
func vaultImportsToProto(vs []models.VaultImport) []*dbpb.VaultImport {
	if len(vs) == 0 {
		return nil
	}
	out := make([]*dbpb.VaultImport, 0, len(vs))
	for i := range vs {
		out = append(out, vaultImportToProto(vs[i]))
	}
	return out
}

// variableSetsFromProto converts a list of proto variable sets into the
// model's variable sets (F-21.1.3). An empty list yields nil.
func variableSetsFromProto(sets []*dbpb.VariableSet) []models.VariableSet {
	if len(sets) == 0 {
		return nil
	}
	out := make([]models.VariableSet, 0, len(sets))
	for _, s := range sets {
		out = append(out, variableSetFromProto(s))
	}
	return out
}

// variableSetsToProto converts the model's variable sets into a list of proto
// variable sets (F-21.1.3). An empty slice yields nil.
func variableSetsToProto(sets []models.VariableSet) []*dbpb.VariableSet {
	if len(sets) == 0 {
		return nil
	}
	out := make([]*dbpb.VariableSet, 0, len(sets))
	for i := range sets {
		out = append(out, variableSetToProto(sets[i]))
	}
	return out
}

// secretSourceFromProto converts a proto secret source into the model's secret
// source (F-21.1.3 / F-12).
func secretSourceFromProto(s *dbpb.SecretSource) models.SecretSource {
	return models.SecretSource{
		Name:     s.GetName(),
		Kind:     s.GetKind(),
		Path:     s.GetPath(),
		Audience: s.GetAudience(),
	}
}

// secretSourceToProto converts the model's secret source into its proto form
// (F-21.1.3 / F-12).
func secretSourceToProto(s models.SecretSource) *dbpb.SecretSource {
	return &dbpb.SecretSource{
		Name:     s.Name,
		Kind:     s.Kind,
		Path:     s.Path,
		Audience: s.Audience,
	}
}

// secretSourcesFromProto converts a list of proto secret sources into the
// model's secret sources (F-21.1.3 / F-12). An empty list yields nil.
func secretSourcesFromProto(srcs []*dbpb.SecretSource) []models.SecretSource {
	if len(srcs) == 0 {
		return nil
	}
	out := make([]models.SecretSource, 0, len(srcs))
	for _, s := range srcs {
		out = append(out, secretSourceFromProto(s))
	}
	return out
}

// secretSourcesToProto converts the model's secret sources into a list of
// proto secret sources (F-21.1.3 / F-12). An empty slice yields nil.
func secretSourcesToProto(srcs []models.SecretSource) []*dbpb.SecretSource {
	if len(srcs) == 0 {
		return nil
	}
	out := make([]*dbpb.SecretSource, 0, len(srcs))
	for i := range srcs {
		out = append(out, secretSourceToProto(srcs[i]))
	}
	return out
}

// validateVariableSets validates a list of variable sets (F-21.1.3): each set
// has a non-empty, unique name, and each variable in a set has a non-empty
// name (unique within the set).
func validateVariableSets(sets []*dbpb.VariableSet) error {
	seen := make(map[string]bool, len(sets))
	for _, s := range sets {
		if s.GetName() == "" {
			return fmt.Errorf("a variable set has an empty name")
		}
		if seen[s.GetName()] {
			return fmt.Errorf("duplicate variable set name %q", s.GetName())
		}
		seen[s.GetName()] = true
		varSeen := make(map[string]bool, len(s.GetVariables()))
		for _, v := range s.GetVariables() {
			if v.GetName() == "" {
				return fmt.Errorf("variable set %q has a variable with an empty name", s.GetName())
			}
			if varSeen[v.GetName()] {
				return fmt.Errorf("variable set %q has duplicate variable %q", s.GetName(), v.GetName())
			}
			varSeen[v.GetName()] = true
		}
	}
	return nil
}

// validateSecretSources validates a list of secret sources (F-21.1.3 / F-12):
// each source has a non-empty, unique name.
func validateSecretSources(srcs []*dbpb.SecretSource) error {
	seen := make(map[string]bool, len(srcs))
	for _, s := range srcs {
		if s.GetName() == "" {
			return fmt.Errorf("a secret source has an empty name")
		}
		if seen[s.GetName()] {
			return fmt.Errorf("duplicate secret source name %q", s.GetName())
		}
		seen[s.GetName()] = true
	}
	return nil
}

// packageArtifactsFromProto converts a list of proto package references
// (F-21.6) into the model's form. An empty list yields nil.
func packageArtifactsFromProto(refs []*dbpb.PackageArtifact) []models.PackageArtifact {
	if len(refs) == 0 {
		return nil
	}
	out := make([]models.PackageArtifact, 0, len(refs))
	for _, r := range refs {
		out = append(out, models.PackageArtifact{
			Name:            r.GetName(),
			PackageName:     r.GetPackageName(),
			Tag:             r.GetTag(),
			UseLatest:       r.GetUseLatest(),
			AllowPreRelease: r.GetAllowPreRelease(),
			PreReleaseRegex: r.GetPreReleaseRegex(),
		})
	}
	return out
}

// packageArtifactsToProto converts the model's package references (F-21.6)
// into a list of proto references. An empty slice yields nil.
func packageArtifactsToProto(refs []models.PackageArtifact) []*dbpb.PackageArtifact {
	if len(refs) == 0 {
		return nil
	}
	out := make([]*dbpb.PackageArtifact, 0, len(refs))
	for i := range refs {
		out = append(out, &dbpb.PackageArtifact{
			Name:            refs[i].Name,
			PackageName:     refs[i].PackageName,
			Tag:             refs[i].Tag,
			UseLatest:       refs[i].UseLatest,
			AllowPreRelease: refs[i].AllowPreRelease,
			PreReleaseRegex: refs[i].PreReleaseRegex,
		})
	}
	return out
}

// validatePackageArtifacts validates a list of package references (F-21.6):
// each reference has a non-empty, unique name; a reference that pins a
// version (use_latest false) names a non-empty tag; and a pre_release_regex
// (when set) COMPILES (defense in depth — the compiler catches it at import,
// but a JSON-schema create bypasses the compiler).
func validatePackageArtifacts(refs []*dbpb.PackageArtifact) error {
	seen := make(map[string]bool, len(refs))
	for _, r := range refs {
		if r.GetName() == "" {
			return fmt.Errorf("a package reference has an empty name")
		}
		if seen[r.GetName()] {
			return fmt.Errorf("duplicate package reference name %q", r.GetName())
		}
		seen[r.GetName()] = true
		if !r.GetUseLatest() && r.GetTag() == "" {
			return fmt.Errorf("package reference %q pins a version (use_latest is false) but names no tag", r.GetName())
		}
		if r.GetPreReleaseRegex() != "" {
			if _, err := regexp.Compile("(?:" + r.GetPreReleaseRegex() + ")"); err != nil {
				return fmt.Errorf("package reference %q: pre_release_regex %q does not compile: %v", r.GetName(), r.GetPreReleaseRegex(), err)
			}
		}
	}
	return nil
}

// jobDefinitionsFromProto converts a list of proto job definitions into the
// model's job definitions (F-08). A definition's name defaults to its key when
// empty, and its failure mode defaults to FailureModeAll. The definition's
// needs (keys) are not carried on the model: the caller resolves them to
// depends_on ids (see resolveNeedsToDependsOn) after the jobs are created.
// jobDefinitionsFromProto converts the wire JobDefinition forms into STORED
// definitions (F-31 §1: their own table). The denormalized conveniences the
// legacy borrowing required (status, attempt, max_attempts, the spec-flag
// copies) are DERIVED BY THE CLONE PATH from the spec + pipeline defaults at
// run creation — the definitions themselves carry only the authoring form.
func jobDefinitionsFromProto(defs []*dbpb.JobDefinition) []models.JobDefinition {
	out := make([]models.JobDefinition, 0, len(defs))
	for _, def := range defs {
		name := def.GetName()
		if name == "" {
			name = def.GetKey()
		}
		out = append(out, models.JobDefinition{
			Key:         def.GetKey(),
			Name:        name,
			TargetGroup: def.GetTargetGroup(),
			Spec:        specFromProto(def.GetSpec()),
			// The job's environment (F-17) and its automation / approval
			// settings are captured on the definition so a run's instances
			// inherit them (denormalized in createRunAndInstances).
			Environment: def.GetEnvironment(),
			Automation:  automationFromProto(def.GetAutomation()),
			Approval:    approvalPolicyFromProto(def.GetApproval()),
			// The job's labels (F-29) are captured on the definition so a run's
			// instances combine them with the labels of the run's other
			// resources (denormalized in createRunAndInstances).
			Labels: def.GetLabels(),
			// The job's effective variables (F-21.1.3): the union of the job's
			// inline variables and the variables of the variable sets it
			// references (merged at import time by the API). They are
			// denormalized onto each job instance at run creation.
			Variables: variablesFromProto(def.GetVariables()),
			// The job's every-key vault imports (F-21.4): the union of the
			// referenced sets' vault imports (collected at import time by the
			// API). They are denormalized onto each job instance at run
			// creation and expanded at dispatch.
			VaultImports: vaultImportsFromProto(def.GetVaultImports()),
		})
	}
	return out
}

// loadPipelineJobDefinitions loads a pipeline's job definitions (their own
// table, F-31 §1 — formerly the Job rows with run_id IS NULL) in id order.
func (s *Server) loadPipelineJobDefinitions(ctx context.Context, pipelineID uint) ([]models.JobDefinition, error) {
	var defs []models.JobDefinition
	if err := s.db.WithContext(ctx).
		Where("pipeline_id = ?", pipelineID).
		Order("id").Find(&defs).Error; err != nil {
		return nil, err
	}
	// Hydrate the definitions' labels (F-29) from the Label table: the
	// in-memory Labels field is not a column, so it is empty after the load.
	// This is the single place a pipeline's job definitions are read from the
	// database, so every caller (GetPipeline, ListPipelines, and
	// UpdatePipeline's no-jobs branch) gets definitions with their labels
	// populated.
	hydrateJobDefinitionLabels(ctx, s.db, defs)
	return defs, nil
}

// hydrateJobDefinitionLabels fills the definitions' in-memory Labels from the
// Label table (owner_type "job_definition").
func hydrateJobDefinitionLabels(ctx context.Context, db *gorm.DB, defs []models.JobDefinition) {
	if len(defs) == 0 {
		return
	}
	ids := make([]uint, len(defs))
	for i := range defs {
		ids[i] = defs[i].ID
	}
	byOwner := loadLabelsByOwner(db.WithContext(ctx), models.LabelOwnerJobDefinition, ids)
	for i := range defs {
		defs[i].Labels = byOwner[defs[i].ID]
	}
}

// pipelineKeyMap builds a map from a job's id to its key for a set of job
// definitions (F-08). It is used to resolve a job's needs (keys) to the ids
// of the jobs they reference, and to reconstruct needs from depends_on for
// display.
// pipelineKeyMap builds a map from a definition's id to its key for a set of
// job definitions (F-08). It is used to reconstruct needs from depends_on
// for display.
func pipelineKeyMap(defs []models.JobDefinition) map[uint]string {
	m := make(map[uint]string, len(defs))
	for i := range defs {
		if defs[i].Key != "" {
			m[defs[i].ID] = defs[i].Key
		}
	}
	return m
}

// keyToIDMap builds a map from a job's key to its id for a set of jobs (F-08).
// It is used to resolve a job's needs (keys) to the ids of the jobs they
// reference.
func keyToIDMap(defs []models.JobDefinition) map[string]uint {
	m := make(map[string]uint, len(defs))
	for i := range defs {
		if defs[i].Key != "" {
			m[defs[i].Key] = defs[i].ID
		}
	}
	return m
}

// dagProtobufForms reconstructs the wire JobDefinition forms (key, name,
// needs) of a set of STORED definitions, recovering the authoring needs from
// the stored depends_on ids (F-08). Shared by the DAG validators.
func dagProtobufForms(defs []models.JobDefinition) []*dbpb.JobDefinition {
	idToKey := pipelineKeyMap(defs)
	forms := make([]*dbpb.JobDefinition, 0, len(defs))
	for i := range defs {
		forms = append(forms, &dbpb.JobDefinition{
			Key:   defs[i].Key,
			Name:  defs[i].Name,
			Needs: needsFromDependsOn(defs[i].DependsOn, idToKey),
		})
	}
	return forms
}

// resolveNeedsToDependsOn resolves a job's needs (the keys of the jobs it
// depends on, F-08) to the ids of those jobs, using the key->id map. A need
// that cannot be resolved is dropped (best-effort); in practice a pipeline's
// needs reference other jobs in the same pipeline, so every need resolves.
func resolveNeedsToDependsOn(needs []string, keyToID map[string]uint) []uint {
	if len(needs) == 0 {
		return nil
	}
	out := make([]uint, 0, len(needs))
	for _, key := range needs {
		if id, ok := keyToID[key]; ok {
			out = append(out, id)
		}
	}
	if len(out) == 0 {
		return nil
	}
	return out
}

// needsFromDependsOn reconstructs a job's needs (the keys of the jobs it
// depends on) from its depends_on (ids), using the id->key map. It is used to
// present a job's dependencies as keys (the authoring form, F-08) when the
// backend stores them as ids. A dependency whose key is unknown is dropped.
func needsFromDependsOn(dependsOn []uint, idToKey map[uint]string) []string {
	if len(dependsOn) == 0 {
		return nil
	}
	out := make([]string, 0, len(dependsOn))
	for _, id := range dependsOn {
		if key, ok := idToKey[id]; ok {
			out = append(out, key)
		}
	}
	if len(out) == 0 {
		return nil
	}
	return out
}

// toProtoPipelineJobDefinitions converts a pipeline's job definitions into the
// proto JobDefinition list carried on the Pipeline message (F-08). Each
// definition's id is populated so a create/update response carries the ids of
// the job rows that were created.
func toProtoPipelineJobDefinitions(defs []models.JobDefinition, keyMap map[uint]string) []*dbpb.JobDefinition {
	out := make([]*dbpb.JobDefinition, 0, len(defs))
	for i := range defs {
		d := &defs[i]
		out = append(out, &dbpb.JobDefinition{
			Id:           int64(d.ID),
			Key:          d.Key,
			Name:         d.Name,
			TargetGroup:  d.TargetGroup,
			Spec:         specToProto(d.Spec),
			Needs:        needsFromDependsOn(d.DependsOn, keyMap),
			Environment:  d.Environment,
			Automation:   automationToProto(d.Automation),
			Approval:     approvalPolicyToProto(d.Approval),
			Labels:       d.Labels,
			Variables:    variablesToProto(d.Variables),
			VaultImports: vaultImportsToProto(d.VaultImports),
		})
	}
	return out
}

func toProtoPipeline(pipeline *models.Pipeline) *dbpb.Pipeline {
	return &dbpb.Pipeline{
		Id:                              int64(pipeline.ID),
		Name:                            pipeline.Name,
		Description:                     pipeline.Description,
		CreatedAt:                       timestamppb.New(pipeline.CreatedAt),
		UpdatedAt:                       timestamppb.New(pipeline.UpdatedAt),
		FailureMode:                     failureModeToProto(pipeline.FailureMode),
		Jobs:                            toProtoPipelineJobDefinitions(pipeline.Jobs, pipelineKeyMap(pipeline.Jobs)),
		Triggers:                        triggersToProto(pipeline.Triggers),
		Params:                          pipelineParamsToProto(pipeline.Params),
		Version:                         int32(pipeline.Version),
		Secrets:                         secretsToProto(pipeline.Secrets),
		ConcurrencyKeys:                 pipeline.ConcurrencyKeys,
		Labels:                          pipeline.Labels,
		Annotations:                     pipeline.Annotations,
		VariableSets:                    variableSetsToProto(pipeline.VariableSets),
		SecretSources:                   secretSourcesToProto(pipeline.SecretSources),
		SourceFile:                      pipeline.SourceFile,
		SourceHash:                      pipeline.SourceHash,
		PeriodicRefreshInterval:         pipeline.PeriodicRefreshInterval,
		PeriodicRefreshSchedule:         pipeline.PeriodicRefreshSchedule,
		PeriodicRefreshOverridesAllowed: pipeline.AllowsPeriodicRefreshOverrides(),
		Artifacts:                       packageArtifactsToProto(pipeline.Artifacts),
		Disabled:                        pipeline.Disabled,
	}
}

// toProtoPipelineVersion converts a pipeline version snapshot into its proto
// form (F-11). The snapshot's job definitions are presented in the declarative
// JobDefinition form (key, name, target group, needs, spec), so a version can
// be re-executed or re-saved without loss.
func toProtoPipelineVersion(v *models.PipelineVersion) *dbpb.PipelineVersion {
	return &dbpb.PipelineVersion{
		Id:                      int64(v.ID),
		PipelineId:              int64(v.PipelineID),
		Version:                 int32(v.Version),
		Name:                    v.Name,
		Description:             v.Description,
		FailureMode:             failureModeToProto(v.FailureMode),
		Jobs:                    jobDefinitionsToProto(v.Jobs),
		Triggers:                triggersToProto(v.Triggers),
		Params:                  pipelineParamsToProto(v.Params),
		CreatedAt:               timestamppb.New(v.CreatedAt),
		Secrets:                 secretsToProto(v.Secrets),
		ConcurrencyKeys:         v.ConcurrencyKeys,
		Labels:                  v.Labels,
		VariableSets:            variableSetsToProto(v.VariableSets),
		SecretSources:           secretSourcesToProto(v.SecretSources),
		PeriodicRefreshInterval: v.PeriodicRefreshInterval,
		PeriodicRefreshSchedule: v.PeriodicRefreshSchedule,
		Artifacts:               packageArtifactsToProto(v.Artifacts),
	}
}

// jobDefinitionsToProto converts a version snapshot's job definitions into the
// proto JobDefinition list (F-11).
func jobDefinitionsToProto(snapshots []models.JobDefinitionSnapshot) []*dbpb.JobDefinition {
	out := make([]*dbpb.JobDefinition, 0, len(snapshots))
	for i := range snapshots {
		out = append(out, &dbpb.JobDefinition{
			Key:          snapshots[i].Key,
			Name:         snapshots[i].Name,
			TargetGroup:  snapshots[i].TargetGroup,
			Environment:  snapshots[i].Environment,
			Automation:   automationToProto(snapshots[i].Automation),
			Approval:     approvalPolicyToProto(snapshots[i].Approval),
			Needs:        snapshots[i].Needs,
			Spec:         specToProto(snapshots[i].Spec),
			Labels:       snapshots[i].Labels,
			Variables:    variablesToProto(snapshots[i].Variables),
			VaultImports: vaultImportsToProto(snapshots[i].VaultImports),
		})
	}
	return out
}

// snapshotPipelineVersion builds the immutable snapshot of a pipeline's
// definition at its current version (F-11). The job definitions' needs are
// reconstructed from their depends_on (ids) via the key map, so the snapshot
// carries the authoring form (needs, by key) rather than the stored form
// (depends_on, by id). The snapshot is stored as a PipelineVersion row so a
// run bound to this version can be re-executed (or inspected) without loss.
func snapshotPipelineVersion(pipeline *models.Pipeline, defs []models.JobDefinition) *models.PipelineVersion {
	keyMap := pipelineKeyMap(defs)
	snapshots := make([]models.JobDefinitionSnapshot, 0, len(defs))
	for i := range defs {
		snapshots = append(snapshots, models.JobDefinitionSnapshot{
			Key:          defs[i].Key,
			Name:         defs[i].Name,
			TargetGroup:  defs[i].TargetGroup,
			Environment:  defs[i].Environment,
			Automation:   defs[i].Automation,
			Approval:     defs[i].Approval,
			Needs:        needsFromDependsOn(defs[i].DependsOn, keyMap),
			Spec:         defs[i].Spec,
			Labels:       defs[i].Labels,
			Variables:    defs[i].Variables,
			VaultImports: defs[i].VaultImports,
		})
	}
	return &models.PipelineVersion{
		PipelineID:              pipeline.ID,
		Version:                 pipeline.Version,
		Name:                    pipeline.Name,
		Description:             pipeline.Description,
		FailureMode:             pipeline.FailureMode,
		Jobs:                    snapshots,
		Triggers:                pipeline.Triggers,
		Params:                  pipeline.Params,
		Secrets:                 pipeline.Secrets,
		ConcurrencyKeys:         pipeline.ConcurrencyKeys,
		Labels:                  pipeline.Labels,
		VariableSets:            pipeline.VariableSets,
		SecretSources:           pipeline.SecretSources,
		PeriodicRefreshInterval: pipeline.PeriodicRefreshInterval,
		PeriodicRefreshSchedule: pipeline.PeriodicRefreshSchedule,
		Artifacts:               pipeline.Artifacts,
	}
}

// upstreamClaimsToStruct converts a run's or job's upstream claims (a JSON
// object of arbitrary values, e.g. a time.Time) into a protobuf Struct so it
// can cross the gRPC boundary without flattening complex values to strings. A
// nil or empty map yields a nil Struct (the proto's "absent" representation).
func upstreamClaimsToStruct(claims map[string]any) *structpb.Struct {
	if len(claims) == 0 {
		return nil
	}
	s, err := structpb.NewStruct(claims)
	if err != nil {
		// A claim value that is not JSON-encodable (e.g. a time.Time) would
		// fail here; that cannot happen for OIDC claims, which are JSON
		// scalars, objects, or lists. Fall back to an empty struct rather
		// than dropping the run's other fields.
		return &structpb.Struct{Fields: map[string]*structpb.Value{}}
	}
	return s
}

// upstreamClaimsFromStruct converts a protobuf Struct of upstream claims back
// to a JSON-object map (nil for an absent/empty struct). Each field's value is
// decoded to its Go representation (a nested object becomes a map, a list a
// slice, a number a float64), so a complex claim keeps its structure.
func upstreamClaimsFromStruct(s *structpb.Struct) map[string]any {
	if s == nil || len(s.GetFields()) == 0 {
		return nil
	}
	out := make(map[string]any, len(s.GetFields()))
	for k, v := range s.GetFields() {
		out[k] = v.AsInterface()
	}
	return out
}

func toProtoRun(run *models.PipelineRun) *dbpb.PipelineRun {
	proto := &dbpb.PipelineRun{
		Id:              int64(run.ID),
		PipelineId:      int64(run.PipelineID),
		Status:          runStatusToProto(run.Status),
		Trigger:         run.Trigger,
		Params:          run.Params,
		CreatedAt:       timestamppb.New(run.CreatedAt),
		UpdatedAt:       timestamppb.New(run.UpdatedAt),
		TriggerName:     run.TriggerName,
		UpstreamClaims:  upstreamClaimsToStruct(run.UpstreamClaims),
		PipelineVersion: int32(run.PipelineVersion),
		SourceKind:      run.SourceKind,
		SourceReference: run.SourceReference,
		SourceVersion:   run.SourceVersion,
		SourceFileHash:  run.SourceFileHash,
		Artifacts:       run.Artifacts,
		ReleaseName:     run.ReleaseName,
	}
	if run.Pipeline != nil {
		// The pipeline's name (F-09): the scheduler's event loop matches a
		// finished run against the pipelines its event triggers watch by name.
		proto.PipelineName = run.Pipeline.Name
	}
	if run.StartedAt != nil {
		proto.StartedAt = timestamppb.New(*run.StartedAt)
	}
	if run.FinishedAt != nil {
		proto.FinishedAt = timestamppb.New(*run.FinishedAt)
	}
	if run.SourceRunID != nil {
		proto.SourceRunId = int64(*run.SourceRunID)
	}
	if run.RestoresRunID != nil {
		proto.RestoresRunId = int64(*run.RestoresRunID)
	}
	return proto
}

func toProtoJob(job *models.Job) *dbpb.Job {
	proto := &dbpb.Job{
		Id:                     int64(job.ID),
		Name:                   job.Name,
		Status:                 jobStatusToProto(job.Status),
		TargetGroup:            job.TargetGroup,
		CreatedAt:              timestamppb.New(job.CreatedAt),
		UpdatedAt:              timestamppb.New(job.UpdatedAt),
		Spec:                   specToProto(job.Spec),
		Attempt:                int32(job.Attempt),
		MaxAttempts:            int32(job.MaxAttempts),
		DependsOn:              dependsOnToProto(job.DependsOn),
		StepResults:            stepResultsToProto(job.StepResults),
		Outputs:                job.Outputs,
		IgnoreFailed:           job.IgnoreFailed,
		FailureMode:            failureModeToProto(job.FailureMode),
		StepBarrier:            job.StepBarrier,
		Key:                    job.Key,
		TriggerName:            job.TriggerName,
		TriggerType:            job.TriggerType,
		UpstreamClaims:         upstreamClaimsToStruct(job.UpstreamClaims),
		RunParams:              job.RunParams,
		Secrets:                secretsToProto(job.Secrets),
		ApprovalMessage:        job.ApprovalMessage,
		ApprovalDecision:       job.ApprovalDecision,
		ApprovalActor:          job.ApprovalActor,
		ApprovalReason:         job.ApprovalReason,
		ApprovalApprovers:      nonNilStrings(job.ApprovalApprovers),
		ApprovalQuorum:         int32(job.ApprovalQuorum),
		ApprovalStep:           job.ApprovalStep,
		ConcurrencyKeys:        job.ConcurrencyKeys,
		ConcurrencyAdmitted:    job.ConcurrencyAdmitted,
		Environment:            job.Environment,
		Automation:             automationToProto(job.Automation),
		Approval:               approvalPolicyToProto(job.Approval),
		Labels:                 job.Labels,
		Variables:              variablesToProto(job.Variables),
		VaultImports:           vaultImportsToProto(job.VaultImports),
		Artifacts:              job.Artifacts,
		Branch:                 job.Branch,
		DependencyObservations: dependencyObservationsToProto(job.DependencyObservations),
		CarriedOver:            job.CarriedOver,
	}
	if job.ConcurrencyAdmittedAt != nil {
		proto.ConcurrencyAdmittedAt = timestamppb.New(*job.ConcurrencyAdmittedAt)
	}
	if job.PipelineID != nil {
		proto.PipelineId = int64(*job.PipelineID)
	}
	if job.RunID != nil {
		proto.RunId = int64(*job.RunID)
	}
	if job.StartedAt != nil {
		proto.StartedAt = timestamppb.New(*job.StartedAt)
	}
	if job.FinishedAt != nil {
		proto.FinishedAt = timestamppb.New(*job.FinishedAt)
	}
	if job.ApprovalRequestedAt != nil {
		proto.ApprovalRequestedAt = timestamppb.New(*job.ApprovalRequestedAt)
	}
	if job.ApprovalDecidedAt != nil {
		proto.ApprovalDecidedAt = timestamppb.New(*job.ApprovalDecidedAt)
	}
	if job.RestoresJobID != nil {
		proto.RestoresJobId = int64(*job.RestoresJobID)
	}
	return proto
}

// dependencyObservationsToProto converts the model's dependency observations
// (F-22) into their proto form. An empty list yields nil.
func dependencyObservationsToProto(obs []models.DependencyObservation) []*dbpb.DependencyObservation {
	if len(obs) == 0 {
		return nil
	}
	out := make([]*dbpb.DependencyObservation, len(obs))
	for i, o := range obs {
		out[i] = &dbpb.DependencyObservation{
			Key:     o.Key,
			Status:  jobStatusToProto(o.Status),
			Outputs: o.Outputs,
		}
	}
	return out
}

// dependencyObservationsFromProto converts a list of proto dependency
// observations (F-22) into the model's form. An empty list yields nil.
func dependencyObservationsFromProto(obs []*dbpb.DependencyObservation) ([]models.DependencyObservation, error) {
	if len(obs) == 0 {
		return nil, nil
	}
	out := make([]models.DependencyObservation, len(obs))
	for i, o := range obs {
		status, err := jobStatusFromProto(o.GetStatus())
		if err != nil {
			return nil, err
		}
		out[i] = models.DependencyObservation{
			Key:     o.GetKey(),
			Status:  status,
			Outputs: o.GetOutputs(),
		}
	}
	return out, nil
}

// dependsOnFromProto converts a list of proto job ids into the model's
// []uint. An empty list yields nil.
func dependsOnFromProto(ids []int64) []uint {
	if len(ids) == 0 {
		return nil
	}
	out := make([]uint, len(ids))
	for i, id := range ids {
		out[i] = uint(id)
	}
	return out
}

// dependsOnToProto converts the model's []uint into a list of proto job ids.
// An empty list yields nil.
func dependsOnToProto(ids []uint) []int64 {
	if len(ids) == 0 {
		return nil
	}
	out := make([]int64, len(ids))
	for i, id := range ids {
		out[i] = int64(id)
	}
	return out
}

// stepResultsFromProto converts a list of proto StepResults into the model's
// []StepResult. An empty list yields nil.
func stepResultsFromProto(results []*dbpb.StepResult) []models.StepResult {
	if len(results) == 0 {
		return nil
	}
	out := make([]models.StepResult, len(results))
	for i, r := range results {
		out[i] = models.StepResult{
			Name:    r.GetName(),
			Status:  stepStatusFromProto(r.GetStatus()),
			Error:   r.GetError(),
			Outputs: r.GetOutputs(),
		}
	}
	return out
}

// stepResultsToProto converts the model's []StepResult into a list of proto
// StepResults. An empty list yields nil.
func stepResultsToProto(results []models.StepResult) []*dbpb.StepResult {
	if len(results) == 0 {
		return nil
	}
	out := make([]*dbpb.StepResult, len(results))
	for i, r := range results {
		out[i] = &dbpb.StepResult{
			Name:    r.Name,
			Status:  stepStatusToProto(r.Status),
			Error:   r.Error,
			Outputs: r.Outputs,
		}
	}
	return out
}

func stepStatusFromProto(status dbpb.StepStatus) models.StepStatus {
	switch status {
	case dbpb.StepStatus_STEP_STATUS_SUCCEEDED:
		return models.StepStatusSucceeded
	case dbpb.StepStatus_STEP_STATUS_SKIPPED:
		return models.StepStatusSkipped
	case dbpb.StepStatus_STEP_STATUS_TIMED_OUT:
		return models.StepStatusTimedOut
	default:
		return models.StepStatusFailed
	}
}

func stepStatusToProto(status models.StepStatus) dbpb.StepStatus {
	switch status {
	case models.StepStatusSucceeded:
		return dbpb.StepStatus_STEP_STATUS_SUCCEEDED
	case models.StepStatusSkipped:
		return dbpb.StepStatus_STEP_STATUS_SKIPPED
	case models.StepStatusTimedOut:
		return dbpb.StepStatus_STEP_STATUS_TIMED_OUT
	default:
		return dbpb.StepStatus_STEP_STATUS_FAILED
	}
}

// specFromProto converts a proto JobSpec into the model's JobSpec. A nil
// proto yields a zero-value spec (no steps).
func specFromProto(spec *dbpb.JobSpec) models.JobSpec {
	if spec == nil {
		return models.JobSpec{}
	}
	steps := make([]models.JobStep, 0, len(spec.GetSteps()))
	for _, step := range spec.GetSteps() {
		steps = append(steps, models.JobStep{
			// Name rides the journey (F-21.1.2): the step's friendly identity
			// survives the definition → instance → wire conversions so a run's
			// steps keep their names (conditions, step results, and the UI's
			// step labels all key off it). Dropping it here silently degraded
			// every named step to its positional fallback ("step<i>").
			Name:         step.GetName(),
			Type:         step.GetType(),
			Workdir:      step.GetWorkdir(),
			Env:          step.GetEnv(),
			Timeout:      step.GetTimeout().AsDuration(),
			Params:       paramsFromProto(step.GetParams()),
			Condition:    step.GetCondition(),
			IgnoreFailed: step.GetIgnoreFailed(),
			Once:         step.GetOnce(),
		})
	}
	return models.JobSpec{
		Steps:           steps,
		Timeout:         spec.GetTimeout().AsDuration(),
		Retry:           retryPolicyFromProto(spec.GetRetry()),
		IgnoreFailed:    spec.GetIgnoreFailed(),
		FailureMode:     failureModeFromProto(spec.GetFailureMode()),
		StepBarrier:     spec.GetStepBarrier(),
		ConcurrencyKeys: spec.GetConcurrencyKeys(),
		Branch:          spec.GetBranch(),
	}
}

// specToProto converts the model's JobSpec into a proto JobSpec. A spec with
// no steps, no timeout, and no retry policy yields a nil proto (so it
// round-trips to an empty spec).
func specToProto(spec models.JobSpec) *dbpb.JobSpec {
	if len(spec.Steps) == 0 && spec.Timeout == 0 && spec.Retry == nil && spec.FailureMode == "" && !spec.StepBarrier && !spec.Branch && len(spec.ConcurrencyKeys) == 0 {
		return nil
	}
	steps := make([]*dbpb.JobStep, 0, len(spec.Steps))
	for _, step := range spec.Steps {
		steps = append(steps, &dbpb.JobStep{
			// Name round-trips (F-21.1.2): the step's friendly identity is
			// carried back to the wire so consumers (the executor's condition
			// context, the UI's step labels) see the authored name.
			Name:         step.Name,
			Type:         step.Type,
			Workdir:      step.Workdir,
			Env:          step.Env,
			Timeout:      durationpb.New(step.Timeout),
			Params:       paramsToProto(step.Params),
			Condition:    step.Condition,
			IgnoreFailed: step.IgnoreFailed,
			Once:         step.Once,
		})
	}
	return &dbpb.JobSpec{
		Steps:           steps,
		Timeout:         durationpb.New(spec.Timeout),
		Retry:           retryPolicyToProto(spec.Retry),
		IgnoreFailed:    spec.IgnoreFailed,
		FailureMode:     failureModeToProto(spec.FailureMode),
		StepBarrier:     spec.StepBarrier,
		ConcurrencyKeys: spec.ConcurrencyKeys,
		Branch:          spec.Branch,
	}
}

// retryPolicyFromProto converts a proto RetryPolicy into the model's
// RetryPolicy. A nil proto yields a nil policy (the job is never retried).
func retryPolicyFromProto(policy *dbpb.RetryPolicy) *models.RetryPolicy {
	if policy == nil {
		return nil
	}
	return &models.RetryPolicy{
		MaxAttempts: int(policy.GetMaxAttempts()),
		Backoff:     policy.GetBackoff().AsDuration(),
	}
}

// retryPolicyToProto converts the model's RetryPolicy into a proto
// RetryPolicy. A nil policy yields a nil proto.
func retryPolicyToProto(policy *models.RetryPolicy) *dbpb.RetryPolicy {
	if policy == nil {
		return nil
	}
	return &dbpb.RetryPolicy{
		MaxAttempts: int32(policy.MaxAttempts),
		Backoff:     durationpb.New(policy.Backoff),
	}
}

// paramsFromProto converts a proto params map into the model's params map.
func paramsFromProto(in map[string]*dbpb.ParamValue) map[string]*models.ParamValue {
	if len(in) == 0 {
		return nil
	}
	out := make(map[string]*models.ParamValue, len(in))
	for k, v := range in {
		out[k] = &models.ParamValue{
			String:  v.GetString_(),
			Strings: v.GetStrings(),
		}
	}
	return out
}

// paramsToProto converts the model's params map into a proto params map.
func paramsToProto(in map[string]*models.ParamValue) map[string]*dbpb.ParamValue {
	if len(in) == 0 {
		return nil
	}
	out := make(map[string]*dbpb.ParamValue, len(in))
	for k, v := range in {
		out[k] = &dbpb.ParamValue{
			String_: v.String,
			Strings: v.Strings,
		}
	}
	return out
}

func toProtoAgent(agent *models.Agent) *dbpb.Agent {
	proto := &dbpb.Agent{Id: int64(agent.ID), Name: agent.Name, Group: agent.Group, Address: agent.Address, Environments: agent.Environments, Labels: agent.Labels}
	if agent.LastSeenAt != nil {
		proto.LastSeenAt = timestamppb.New(*agent.LastSeenAt)
	}
	return proto
}

// automationToProto maps a model Automation onto the proto enum. An empty
// value maps to AUTOMATION_UNSPECIFIED (the job sets no automation of its own).
func automationToProto(a models.Automation) dbpb.Automation {
	switch a {
	case models.AutomationAutomatic:
		return dbpb.Automation_AUTOMATION_AUTOMATIC
	case models.AutomationManual:
		return dbpb.Automation_AUTOMATION_MANUAL
	default:
		return dbpb.Automation_AUTOMATION_UNSPECIFIED
	}
}

// automationFromProto maps a proto Automation onto the model type.
// AUTOMATION_UNSPECIFIED maps to the empty value (no automation set).
func automationFromProto(a dbpb.Automation) models.Automation {
	switch a {
	case dbpb.Automation_AUTOMATION_AUTOMATIC:
		return models.AutomationAutomatic
	case dbpb.Automation_AUTOMATION_MANUAL:
		return models.AutomationManual
	default:
		return ""
	}
}

// approvalPolicyToProto maps a model ApprovalPolicy onto the proto enum. An
// empty value maps to APPROVAL_POLICY_UNSPECIFIED (the job defers to its
// environment's flag).
func approvalPolicyToProto(p models.ApprovalPolicy) dbpb.ApprovalPolicy {
	switch p {
	case models.ApprovalPolicyNone:
		return dbpb.ApprovalPolicy_APPROVAL_POLICY_NONE
	case models.ApprovalPolicyRequired:
		return dbpb.ApprovalPolicy_APPROVAL_POLICY_REQUIRED
	default:
		return dbpb.ApprovalPolicy_APPROVAL_POLICY_UNSPECIFIED
	}
}

// approvalPolicyFromProto maps a proto ApprovalPolicy onto the model type.
// APPROVAL_POLICY_UNSPECIFIED maps to the empty value (defer to the
// environment's flag).
func approvalPolicyFromProto(p dbpb.ApprovalPolicy) models.ApprovalPolicy {
	switch p {
	case dbpb.ApprovalPolicy_APPROVAL_POLICY_NONE:
		return models.ApprovalPolicyNone
	case dbpb.ApprovalPolicy_APPROVAL_POLICY_REQUIRED:
		return models.ApprovalPolicyRequired
	default:
		return ""
	}
}

func toProtoJobExecution(execution *models.JobExecution) *dbpb.JobExecution {
	proto := &dbpb.JobExecution{
		Id:          int64(execution.ID),
		JobId:       int64(execution.JobID),
		AgentName:   execution.AgentName,
		Attempt:     int32(execution.Attempt),
		Status:      jobStatusToProto(execution.Status),
		StepResults: stepResultsToProto(execution.StepResults),
		Outputs:     execution.Outputs,
		Labels:      execution.Labels,
	}
	if execution.StartedAt != nil {
		proto.StartedAt = timestamppb.New(*execution.StartedAt)
	}
	if execution.FinishedAt != nil {
		proto.FinishedAt = timestamppb.New(*execution.FinishedAt)
	}
	// F-13.1: the park record (when the execution parked at an approval gate).
	if execution.ParkedAt != nil {
		proto.ParkedAt = timestamppb.New(*execution.ParkedAt)
	}
	if execution.ParkCheckpoint != nil {
		proto.ParkCheckpoint = &dbpb.ParkCheckpoint{
			GateStep:          execution.ParkCheckpoint.GateStep,
			StepResults:       stepResultsToProto(execution.ParkCheckpoint.StepResults),
			ElapsedBeforePark: durationpb.New(execution.ParkCheckpoint.ElapsedBeforePark),
		}
	}
	return proto
}

// failureModeToProto converts a model FailureMode into its proto form. An
// empty value yields UNSPECIFIED (the caller then applies the default).
func failureModeToProto(mode models.FailureMode) dbpb.FailureMode {
	switch mode {
	case models.FailureModeBestEffort:
		return dbpb.FailureMode_FAILURE_MODE_BEST_EFFORT
	case models.FailureModeAny:
		return dbpb.FailureMode_FAILURE_MODE_ANY
	case models.FailureModeAll:
		return dbpb.FailureMode_FAILURE_MODE_ALL
	default:
		return dbpb.FailureMode_FAILURE_MODE_UNSPECIFIED
	}
}

// failureModeFromProto converts a proto FailureMode into its model form.
// UNSPECIFIED yields "" (the caller then applies the default).
func failureModeFromProto(mode dbpb.FailureMode) models.FailureMode {
	switch mode {
	case dbpb.FailureMode_FAILURE_MODE_BEST_EFFORT:
		return models.FailureModeBestEffort
	case dbpb.FailureMode_FAILURE_MODE_ANY:
		return models.FailureModeAny
	case dbpb.FailureMode_FAILURE_MODE_ALL:
		return models.FailureModeAll
	default:
		return ""
	}
}

func toProtoIDPSigningKey(key *models.IDPSigningKey) *dbpb.IDPSigningKey {
	return &dbpb.IDPSigningKey{
		Kid:       key.Kid,
		IsCurrent: key.IsCurrent,
		NotBefore: timestamppb.New(key.NotBefore),
		ExpiresAt: timestamppb.New(key.ExpiresAt),
		Pem:       key.Pem,
	}
}

func signingKeyFromProto(key *dbpb.IDPSigningKey) (*models.IDPSigningKey, error) {
	if key.GetKid() == "" {
		return nil, status.Error(codes.InvalidArgument, "kid is required")
	}
	if key.GetPem() == "" {
		return nil, status.Error(codes.InvalidArgument, "pem is required")
	}
	mk := &models.IDPSigningKey{
		Kid:       key.GetKid(),
		IsCurrent: key.GetIsCurrent(),
		NotBefore: time.Now().UTC(),
		ExpiresAt: time.Now().UTC(),
		Pem:       key.GetPem(),
	}
	if ts := key.GetNotBefore(); ts != nil {
		mk.NotBefore = ts.AsTime()
	}
	if ts := key.GetExpiresAt(); ts != nil {
		mk.ExpiresAt = ts.AsTime()
	}
	return mk, nil
}

func toProtoIDPAuthCode(code *models.IDPAuthCode) *dbpb.IDPAuthCode {
	return &dbpb.IDPAuthCode{
		Code:          code.Code,
		ClientId:      code.ClientID,
		RedirectUri:   code.RedirectURI,
		CodeChallenge: code.CodeChallenge,
		Subject:       code.Subject,
		Name:          code.Name,
		Email:         code.Email,
		Roles:         code.Roles,
		CreatedAt:     timestamppb.New(code.CreatedAt),
	}
}

// userPrincipalID renders a user's numeric id as the RoleBinding principal
// id (the single source of truth for user roles; cf. service accounts).
func userPrincipalID(id uint) string {
	return strconv.FormatUint(uint64(id), 10)
}

// userRolesFromBindings projects a user's bindings onto the distinct role
// names they confer (any origin), sorted for determinism. Scope is a
// property of the ROLE (not the binding), so the projection carries no
// scope filter: the authz engine resolves each role's pipeline scope from
// the role catalog when evaluating the token's roles claim.
func userRolesFromBindings(bindings []models.RoleBinding) []string {
	seen := map[string]bool{}
	roles := []string{}
	for _, b := range bindings {
		if !seen[b.RoleName] {
			seen[b.RoleName] = true
			roles = append(roles, b.RoleName)
		}
	}
	sort.Strings(roles)
	return roles
}

// loadUserBindings loads every RoleBinding for a user (numeric id).
func (s *Server) loadUserBindings(ctx context.Context, tx *gorm.DB, userID uint) ([]models.RoleBinding, error) {
	q := s.db.WithContext(ctx)
	if tx != nil {
		q = tx
	}
	var bindings []models.RoleBinding
	if err := q.Where("principal_kind = ? AND principal_id = ?", "user", userPrincipalID(userID)).
		Order("id").Find(&bindings).Error; err != nil {
		return nil, err
	}
	return bindings, nil
}

// hydrateUserRoles overwrites user.Roles with the projection of the user's
// bindings — the single source of truth. The Roles column is a vestige kept
// for the wire shape; bindings own the fact.
func (s *Server) hydrateUserRoles(ctx context.Context, user *models.IDPUser) error {
	bindings, err := s.loadUserBindings(ctx, nil, user.ID)
	if err != nil {
		return err
	}
	user.Roles = userRolesFromBindings(bindings)
	return nil
}

// hydrateUserRolesBatch is the ListIDPUsers counterpart: one bindings query
// for the whole page, grouped by principal id.
func (s *Server) hydrateUserRolesBatch(ctx context.Context, users []models.IDPUser) error {
	if len(users) == 0 {
		return nil
	}
	ids := make([]string, 0, len(users))
	for i := range users {
		ids = append(ids, userPrincipalID(users[i].ID))
	}
	var bindings []models.RoleBinding
	if err := s.db.WithContext(ctx).
		Where("principal_kind = ? AND principal_id IN ?", "user", ids).
		Order("id").Find(&bindings).Error; err != nil {
		return err
	}
	byPrincipal := map[string][]string{}
	for _, b := range bindings {
		byPrincipal[b.PrincipalID] = append(byPrincipal[b.PrincipalID], b.RoleName)
	}
	for i := range users {
		roles := byPrincipal[userPrincipalID(users[i].ID)]
		seen := map[string]bool{}
		uniq := []string{}
		for _, r := range roles {
			if !seen[r] {
				seen[r] = true
				uniq = append(uniq, r)
			}
		}
		sort.Strings(uniq)
		users[i].Roles = uniq
	}
	return nil
}

// userProto renders a user with roles hydrated from bindings.
func (s *Server) userProto(ctx context.Context, user *models.IDPUser) (*dbpb.IDPUser, error) {
	if err := s.hydrateUserRoles(ctx, user); err != nil {
		return nil, grpcErr(err)
	}
	return toProtoIDPUser(user), nil
}

// syncUserManualBindingsTx makes the user's manual-origin bindings exactly
// the given role set (additions inserted, removals deleted; other origins
// untouched). Idempotent. Roles already
// bound via the scim_group lane are excluded from the manual set — the
// applicator owns them, so a profile write never duplicates or steals one.
func (s *Server) syncUserManualBindingsTx(tx *gorm.DB, userID uint, want []string) error {
	var groupBound []models.RoleBinding
	if err := tx.Where("principal_kind = ? AND principal_id = ? AND origin = ?",
		"user", userPrincipalID(userID), "scim_group").Find(&groupBound).Error; err != nil {
		return err
	}
	groupOwned := map[string]bool{}
	for _, b := range groupBound {
		groupOwned[b.RoleName] = true
	}
	wantSet := map[string]bool{}
	for _, r := range want {
		if r != "" && !groupOwned[r] {
			wantSet[r] = true
		}
	}
	var current []models.RoleBinding
	if err := tx.Where("principal_kind = ? AND principal_id = ? AND origin = ?",
		"user", userPrincipalID(userID), "manual").Find(&current).Error; err != nil {
		return err
	}
	have := map[string]bool{}
	for _, b := range current {
		have[b.RoleName] = true
		if !wantSet[b.RoleName] {
			if err := tx.Delete(&b).Error; err != nil {
				return err
			}
		}
	}
	for role := range wantSet {
		if !have[role] {
			if err := tx.Create(&models.RoleBinding{
				PrincipalKind: "user",
				PrincipalID:   userPrincipalID(userID),
				RoleName:      role,
				Origin:        "manual",
			}).Error; err != nil {
				return err
			}
		}
	}
	return nil
}

// syncUserManualBindings wraps syncUserManualBindingsTx in its own
// transaction.
func (s *Server) syncUserManualBindings(ctx context.Context, userID uint, want []string) error {
	return s.db.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		return s.syncUserManualBindingsTx(tx, userID, want)
	})
}

func toProtoIDPUser(user *models.IDPUser) *dbpb.IDPUser {
	out := &dbpb.IDPUser{
		Id:                    int64(user.ID),
		Username:              user.Username,
		FirstName:             user.FirstName,
		LastName:              user.LastName,
		Email:                 user.Email,
		PasswordHash:          user.PasswordHash,
		Roles:                 nonNilRoles(user.Roles),
		CreatedAt:             timestamppb.New(user.CreatedAt),
		UpdatedAt:             timestamppb.New(user.UpdatedAt),
		ApiKeyFailedCount:     int32(user.APIKeyFailedCount),
		Active:                user.Active,
		ExternalId:            user.ExternalID,
		Provisioned:           user.Provisioned,
		TemporaryPasswordHash: user.TemporaryPasswordHash,
	}
	if user.APIKeyLockedUntil != nil {
		out.ApiKeyLockedUntil = timestamppb.New(*user.APIKeyLockedUntil)
	}
	if user.DeletedAt != nil {
		out.DeletedAt = timestamppb.New(*user.DeletedAt)
	}
	if user.TemporaryPasswordValidUntil != nil {
		out.TemporaryPasswordValidUntil = timestamppb.New(*user.TemporaryPasswordValidUntil)
	}
	return out
}

// tsOrNil converts a protobuf timestamp to a *time.Time (nil when absent),
// keeping "unset" representable on the wire for nullable instants.
func tsOrNil(ts *timestamppb.Timestamp) *time.Time {
	if ts == nil {
		return nil
	}
	t := ts.AsTime()
	return &t
}

// toProtoIDPAPIKey renders an API key as its Database-service form. The key
// hash is included (the IdP needs it to verify presented keys); the plaintext
// is never stored and so is never rendered.
func toProtoIDPAPIKey(key *models.IDPAPIKey) *dbpb.IDPAPIKey {
	out := &dbpb.IDPAPIKey{
		Id:            int64(key.ID),
		OwnerId:       int64(key.OwnerID),
		Description:   key.Description,
		KeyHash:       key.KeyHash,
		KeyPrefix:     key.KeyPrefix,
		PipelineScope: int64sFromUint(key.PipelineScope),
		CreatedAt:     timestamppb.New(key.CreatedAt),
		UpdatedAt:     timestamppb.New(key.UpdatedAt),
	}
	if !key.ExpiresAt.IsZero() {
		out.ExpiresAt = timestamppb.New(key.ExpiresAt)
	}
	return out
}

// int64sFromUint converts a model uint list to a proto int64 list (the
// wire's pipeline-scope type).
func int64sFromUint(in []uint) []int64 {
	out := make([]int64, len(in))
	for i, v := range in {
		out[i] = int64(v)
	}
	return out
}

func runStatusToProto(status models.RunStatus) dbpb.RunStatus {
	switch status {
	case models.RunStatusPending:
		return dbpb.RunStatus_RUN_STATUS_PENDING
	case models.RunStatusRunning:
		return dbpb.RunStatus_RUN_STATUS_RUNNING
	case models.RunStatusSucceeded:
		return dbpb.RunStatus_RUN_STATUS_SUCCEEDED
	case models.RunStatusFailed:
		return dbpb.RunStatus_RUN_STATUS_FAILED
	case models.RunStatusCancelled:
		return dbpb.RunStatus_RUN_STATUS_CANCELLED
	case models.RunStatusWaitingGate:
		return dbpb.RunStatus_RUN_STATUS_WAITING_GATE
	default:
		return dbpb.RunStatus_RUN_STATUS_UNSPECIFIED
	}
}

func runStatusFromProto(status dbpb.RunStatus) (models.RunStatus, error) {
	switch status {
	case dbpb.RunStatus_RUN_STATUS_PENDING:
		return models.RunStatusPending, nil
	case dbpb.RunStatus_RUN_STATUS_RUNNING:
		return models.RunStatusRunning, nil
	case dbpb.RunStatus_RUN_STATUS_SUCCEEDED:
		return models.RunStatusSucceeded, nil
	case dbpb.RunStatus_RUN_STATUS_FAILED:
		return models.RunStatusFailed, nil
	case dbpb.RunStatus_RUN_STATUS_CANCELLED:
		return models.RunStatusCancelled, nil
	case dbpb.RunStatus_RUN_STATUS_WAITING_GATE:
		return models.RunStatusWaitingGate, nil
	default:
		return "", fmt.Errorf("unknown run status %v", status)
	}
}

// isTerminalJobStatus reports whether a job status is terminal (the job will
// not change again): succeeded, failed, cancelled, timed_out, or skipped.
func isTerminalJobStatus(status models.JobStatus) bool {
	switch status {
	case models.JobStatusSucceeded, models.JobStatusFailed, models.JobStatusCancelled, models.JobStatusTimedOut, models.JobStatusSkipped:
		return true
	default:
		return false
	}
}

func jobStatusToProto(status models.JobStatus) dbpb.JobStatus {
	switch status {
	case models.JobStatusPending:
		return dbpb.JobStatus_JOB_STATUS_PENDING
	case models.JobStatusRunning:
		return dbpb.JobStatus_JOB_STATUS_RUNNING
	case models.JobStatusSucceeded:
		return dbpb.JobStatus_JOB_STATUS_SUCCEEDED
	case models.JobStatusFailed:
		return dbpb.JobStatus_JOB_STATUS_FAILED
	case models.JobStatusCancelled:
		return dbpb.JobStatus_JOB_STATUS_CANCELLED
	case models.JobStatusTimedOut:
		return dbpb.JobStatus_JOB_STATUS_TIMED_OUT
	case models.JobStatusSkipped:
		return dbpb.JobStatus_JOB_STATUS_SKIPPED
	case models.JobStatusAwaitingApproval:
		return dbpb.JobStatus_JOB_STATUS_AWAITING_APPROVAL
	case models.JobStatusAwaitingProceed:
		return dbpb.JobStatus_JOB_STATUS_AWAITING_PROCEED
	case models.JobStatusParked:
		return dbpb.JobStatus_JOB_STATUS_PARKED
	default:
		return dbpb.JobStatus_JOB_STATUS_UNSPECIFIED
	}
}

func jobStatusFromProto(status dbpb.JobStatus) (models.JobStatus, error) {
	switch status {
	case dbpb.JobStatus_JOB_STATUS_PENDING:
		return models.JobStatusPending, nil
	case dbpb.JobStatus_JOB_STATUS_RUNNING:
		return models.JobStatusRunning, nil
	case dbpb.JobStatus_JOB_STATUS_SUCCEEDED:
		return models.JobStatusSucceeded, nil
	case dbpb.JobStatus_JOB_STATUS_FAILED:
		return models.JobStatusFailed, nil
	case dbpb.JobStatus_JOB_STATUS_CANCELLED:
		return models.JobStatusCancelled, nil
	case dbpb.JobStatus_JOB_STATUS_TIMED_OUT:
		return models.JobStatusTimedOut, nil
	case dbpb.JobStatus_JOB_STATUS_SKIPPED:
		return models.JobStatusSkipped, nil
	case dbpb.JobStatus_JOB_STATUS_AWAITING_APPROVAL:
		return models.JobStatusAwaitingApproval, nil
	case dbpb.JobStatus_JOB_STATUS_AWAITING_PROCEED:
		return models.JobStatusAwaitingProceed, nil
	case dbpb.JobStatus_JOB_STATUS_PARKED:
		return models.JobStatusParked, nil
	default:
		return "", fmt.Errorf("unknown job status %v", status)
	}
}

// jobStatusName maps a job status enum to the short name the UI and the
// event-log payload use (F-23). It mirrors the API's jobStatusName so a
// job_status event published by the database service carries the same status
// string the UI expects.
func jobStatusName(status dbpb.JobStatus) string {
	switch status {
	case dbpb.JobStatus_JOB_STATUS_PENDING:
		return "pending"
	case dbpb.JobStatus_JOB_STATUS_RUNNING:
		return "running"
	case dbpb.JobStatus_JOB_STATUS_SUCCEEDED:
		return "succeeded"
	case dbpb.JobStatus_JOB_STATUS_FAILED:
		return "failed"
	case dbpb.JobStatus_JOB_STATUS_CANCELLED:
		return "cancelled"
	case dbpb.JobStatus_JOB_STATUS_TIMED_OUT:
		return "timed_out"
	case dbpb.JobStatus_JOB_STATUS_SKIPPED:
		return "skipped"
	case dbpb.JobStatus_JOB_STATUS_AWAITING_APPROVAL:
		return "awaiting_approval"
	case dbpb.JobStatus_JOB_STATUS_AWAITING_PROCEED:
		return "awaiting_proceed"
	case dbpb.JobStatus_JOB_STATUS_PARKED:
		return "parked"
	default:
		return "unknown"
	}
}

// runStatusName maps a run status enum to the short name the UI and the
// event-log payload use (F-23).
func runStatusName(status dbpb.RunStatus) string {
	switch status {
	case dbpb.RunStatus_RUN_STATUS_PENDING:
		return "pending"
	case dbpb.RunStatus_RUN_STATUS_RUNNING:
		return "running"
	case dbpb.RunStatus_RUN_STATUS_SUCCEEDED:
		return "succeeded"
	case dbpb.RunStatus_RUN_STATUS_FAILED:
		return "failed"
	case dbpb.RunStatus_RUN_STATUS_CANCELLED:
		return "cancelled"
	case dbpb.RunStatus_RUN_STATUS_WAITING_GATE:
		return "waiting_gate"
	default:
		return "unknown"
	}
}

// grpcErr maps storage errors onto gRPC status codes. An error that is ALREADY
// a gRPC status (deliberately coded by the callee) passes through UNCHANGED —
// its code is the callee's intent (e.g. an InvalidArgument raised deep in a
// transaction must not flatten to Internal).
func grpcErr(err error) error {
	if err == nil {
		return nil
	}
	if st, ok := status.FromError(err); ok {
		return st.Err()
	}
	if errors.Is(err, gorm.ErrRecordNotFound) {
		return status.Error(codes.NotFound, "record not found")
	}
	return status.Error(codes.Internal, err.Error())
}

// ---------------------------------------------------------------------------
// Roles (F-14, RBAC)
// ---------------------------------------------------------------------------
//
// Roles are named sets of permissions; a principal's effective permissions are
// the union of the permissions of every role bound to it (via a token's roles
// claim, a configured claim mapping, or a stored binding). The role and
// binding rows are owned by the Database service so every API replica sees the
// same catalog; each API replica evaluates authorization locally against a
// short-lived cache invalidated by role_change events on the shared event log
// (F-23).

// builtinRoleNames is the set of built-in role names. A custom role may not
// take a built-in name (it would shadow the platform role).
var builtinRoleNames = map[string]bool{
	"admin":    true,
	"operator": true,
	"viewer":   true,
	"user":     true,
}

// builtinRolePermissions is the built-in permission set for each built-in
// role, used to seed the role catalog on startup. It mirrors the built-in
// role definitions the authorization engine (internal/authz) uses.
var builtinRolePermissions = map[string][]string{
	"admin": {
		"pipelines.can-view", "pipelines.can-create", "pipelines.can-edit",
		"pipelines.can-delete", "runs.can-trigger", "runs.can-cancel",
		"runs.can-proceed", "runs.can-restore",
		"jobs.can-approve", "jobs.can-reject", "secrets.can-view",
		"secrets.can-manage", "roles.can-manage", "roles.can-assign",
		"users.can-manage", "api-keys.can-manage", "api-keys.can-list-all",
		"api-keys.can-manage-all", "audit.can-view", "agents.can-view",
		"agents.can-manage",
		"service-accounts.can-view", "service-accounts.can-create",
		"service-accounts.can-edit", "service-accounts.can-rotate-keys",
		"service-accounts.can-disable", "service-accounts.can-enable",
		"service-accounts.can-delete", "service-accounts.can-assign-roles",
		"service-accounts.can-remove-roles", "concurrency-limits.can-view",
		"concurrency-limits.can-manage", "environments.can-view",
		"environments.can-manage", "agent-groups.can-view",
		"agent-groups.can-manage", "ssh-known-hosts.can-view",
		"ssh-known-hosts.can-manage", "source-credentials.can-view",
		"source-credentials.can-manage", "packages.can-view",
		"packages.can-publish", "packages.can-promote",
		"approvals.can-view", "approvals.can-manage",
		"scim-keys.can-view", "scim-keys.can-create", "scim-keys.can-edit",
		"scim-keys.can-revoke", "scim-keys.can-reinstate", "scim-keys.can-delete",
		"scim-mappings.can-view", "scim-mappings.can-create",
		"scim-mappings.can-edit", "scim-mappings.can-delete",
	},
	"operator": {
		"pipelines.can-view", "runs.can-trigger", "runs.can-cancel",
		"jobs.can-approve", "jobs.can-reject", "agents.can-view",
		"concurrency-limits.can-view",
	},
	"viewer": {
		"pipelines.can-view", "secrets.can-view", "agents.can-view",
		"concurrency-limits.can-view",
	},
	"user": {
		"pipelines.can-view", "secrets.can-view", "agents.can-view",
		"api-keys.can-manage", "concurrency-limits.can-view",
	},
}

// SeedBuiltInRoles inserts the built-in roles (admin, operator, viewer, user)
// into the role catalog if they are not already present. It is idempotent and
// is called by the database service on startup (after migration) so every API
// replica sees the same built-in roles. Custom roles are never touched. The
// ADMIN role is special: it is DEFINITIONALLY the whole permission catalog
// (authz.AllPermissions), so seeding RECONCILES its permission set to the
// current catalog — upgrading an existing installation when a new feature
// extends the catalog (a role that merely EXISTS is skipped, but admin must
// converge on "everything").
func (s *Server) SeedBuiltInRoles(ctx context.Context) error {
	for name, perms := range builtinRolePermissions {
		var existing models.Role
		err := s.db.WithContext(ctx).Where("name = ?", name).First(&existing).Error
		if err == nil {
			if name == "admin" && !permsContain(existing.Permissions, perms) {
				// Converge the admin role onto the current catalog (upgrade
				// path: a pre-existing admin predates newer permissions).
				existing.Permissions = nonNilStrings(perms)
				if serr := s.db.WithContext(ctx).Save(&existing).Error; serr != nil {
					return grpcErr(serr)
				}
			}
			continue // already present
		}
		if !errors.Is(err, gorm.ErrRecordNotFound) {
			return grpcErr(err)
		}
		role := &models.Role{
			Name:        name,
			Description: builtinRoleDescription(name),
			BuiltIn:     true,
			Permissions: nonNilStrings(perms),
		}
		if err := s.db.WithContext(ctx).Create(role).Error; err != nil {
			return grpcErr(err)
		}
	}
	return nil
}

// permsContain reports whether have CONTAINS every permission in want (order
// insensitive). Used by the admin-role convergence check in SeedBuiltInRoles.
func permsContain(have, want []string) bool {
	set := make(map[string]bool, len(have))
	for _, p := range have {
		set[p] = true
	}
	for _, p := range want {
		if !set[p] {
			return false
		}
	}
	return true
}

// builtinRoleDescription returns the description of a built-in role.
func builtinRoleDescription(name string) string {
	switch name {
	case "admin":
		return "Platform administrator: every permission."
	case "operator":
		return "Runs a platform: view, trigger and cancel runs, approve/reject gated jobs."
	case "viewer":
		return "Read-only access to pipelines, runs, jobs, logs, artifacts, and agents."
	case "user":
		return "Default role of a registered user: viewer plus self-service (own API keys)."
	default:
		return ""
	}
}

// validateRolePermissions checks that every permission in perms is a known
// permission (a role that names an unknown permission is rejected).
func validateRolePermissions(perms []string) error {
	for _, p := range perms {
		if !knownPermission(p) {
			return status.Errorf(codes.InvalidArgument, "unknown permission %q", p)
		}
	}
	return nil
}

// knownPermission reports whether p is a permission in the catalog. It is the
// database service's local copy of the permission catalog (kept in sync with
// internal/authz.AllPermissions).
func knownPermission(p string) bool {
	switch p {
	case "pipelines.can-view", "pipelines.can-create", "pipelines.can-edit",
		"pipelines.can-delete", "runs.can-trigger", "runs.can-cancel",
		"runs.can-proceed", "runs.can-restore",
		"jobs.can-approve", "jobs.can-reject", "secrets.can-view",
		"secrets.can-manage", "roles.can-manage", "roles.can-assign",
		"users.can-manage", "api-keys.can-manage", "api-keys.can-list-all",
		"api-keys.can-manage-all", "audit.can-view", "agents.can-view",
		"agents.can-manage", "service-accounts.can-view", "service-accounts.can-create",
		"service-accounts.can-edit", "service-accounts.can-rotate-keys",
		"service-accounts.can-disable", "service-accounts.can-enable",
		"service-accounts.can-delete", "service-accounts.can-assign-roles",
		"service-accounts.can-remove-roles", "concurrency-limits.can-view",
		"concurrency-limits.can-manage", "environments.can-view",
		"environments.can-manage", "agent-groups.can-view",
		"agent-groups.can-manage", "ssh-known-hosts.can-view",
		"ssh-known-hosts.can-manage", "source-credentials.can-view",
		"source-credentials.can-manage", "packages.can-view",
		"packages.can-publish", "packages.can-promote",
		"approvals.can-view", "approvals.can-manage",
		"scim-keys.can-view", "scim-keys.can-create", "scim-keys.can-edit",
		"scim-keys.can-revoke", "scim-keys.can-reinstate", "scim-keys.can-delete",
		"scim-mappings.can-view", "scim-mappings.can-create",
		"scim-mappings.can-edit", "scim-mappings.can-delete":
		return true
	default:
		return false
	}
}

// CreateRole creates a custom role. It rejects a name that collides with a
// built-in role or an existing role, and a permission set that names an
// unknown permission.
func (s *Server) CreateRole(ctx context.Context, req *dbpb.CreateRoleRequest) (*dbpb.Role, error) {
	name := req.GetName()
	if name == "" {
		return nil, status.Error(codes.InvalidArgument, "role name is required")
	}
	if builtinRoleNames[name] {
		return nil, status.Errorf(codes.InvalidArgument, "role name %q is a built-in role", name)
	}
	if err := validateRolePermissions(req.GetPermissions()); err != nil {
		return nil, err
	}
	pipelineIDs, err := normalizeRolePipelineIDs(req.GetPipelineIds())
	if err != nil {
		return nil, err
	}
	var existing models.Role
	if err := s.db.WithContext(ctx).Where("name = ?", name).First(&existing).Error; err == nil {
		return nil, status.Errorf(codes.AlreadyExists, "role %q already exists", name)
	} else if !errors.Is(err, gorm.ErrRecordNotFound) {
		return nil, grpcErr(err)
	}
	role := &models.Role{
		Name:        name,
		Description: req.GetDescription(),
		BuiltIn:     false,
		Permissions: nonNilStrings(req.GetPermissions()),
		Includes:    nonNilStrings(req.GetIncludes()),
		PipelineIDs: pipelineIDs,
	}
	if err := s.db.WithContext(ctx).Create(role).Error; err != nil {
		return nil, grpcErr(err)
	}
	return toProtoRole(role), nil
}

// GetRole returns a role by name. A missing role returns NotFound.
func (s *Server) GetRole(ctx context.Context, req *dbpb.GetRoleRequest) (*dbpb.Role, error) {
	name := req.GetName()
	if name == "" {
		return nil, status.Error(codes.InvalidArgument, "role name is required")
	}
	var role models.Role
	if err := s.db.WithContext(ctx).Where("name = ?", name).First(&role).Error; err != nil {
		if errors.Is(err, gorm.ErrRecordNotFound) {
			return nil, status.Error(codes.NotFound, "role not found")
		}
		return nil, grpcErr(err)
	}
	return toProtoRole(&role), nil
}

// ListRoles returns every role (built-in and custom), ordered by name.
func (s *Server) ListRoles(ctx context.Context, _ *dbpb.ListRolesRequest) (*dbpb.ListRolesResponse, error) {
	var roles []models.Role
	if err := s.db.WithContext(ctx).Order("name").Find(&roles).Error; err != nil {
		return nil, grpcErr(err)
	}
	response := &dbpb.ListRolesResponse{}
	for i := range roles {
		response.Roles = append(response.Roles, toProtoRole(&roles[i]))
	}
	return response, nil
}

// UpdateRole edits a custom role's description, permission set, and included
// roles. It rejects built-in roles (their permission sets are fixed). A
// missing role returns NotFound. With new_name set (and different from name)
// the role is RENAMED in the same transaction: every binding and every other
// role's includes that referenced the old name are re-pointed, so nothing
// dangles. A rename onto a built-in or existing name is rejected.
func (s *Server) UpdateRole(ctx context.Context, req *dbpb.UpdateRoleRequest) (*dbpb.Role, error) {
	name := req.GetName()
	if name == "" {
		return nil, status.Error(codes.InvalidArgument, "role name is required")
	}
	var role models.Role
	if err := s.db.WithContext(ctx).Where("name = ?", name).First(&role).Error; err != nil {
		if errors.Is(err, gorm.ErrRecordNotFound) {
			return nil, status.Error(codes.NotFound, "role not found")
		}
		return nil, grpcErr(err)
	}
	if role.BuiltIn {
		return nil, status.Errorf(codes.InvalidArgument, "role %q is built-in and cannot be edited", name)
	}
	if req.GetDescription() != "" {
		role.Description = req.GetDescription()
	}
	if len(req.GetPermissions()) > 0 {
		if err := validateRolePermissions(req.GetPermissions()); err != nil {
			return nil, err
		}
		role.Permissions = nonNilStrings(req.GetPermissions())
	}
	if len(req.GetIncludes()) > 0 {
		role.Includes = nonNilStrings(req.GetIncludes())
	}
	if req.GetPipelineIdsSet() {
		pipelineIDs, err := normalizeRolePipelineIDs(req.GetPipelineIds())
		if err != nil {
			return nil, err
		}
		role.PipelineIDs = pipelineIDs
	}
	newName := strings.TrimSpace(req.GetNewName())
	renaming := newName != "" && newName != name
	if renaming {
		if builtinRoleNames[newName] {
			return nil, status.Errorf(codes.InvalidArgument, "role name %q is a built-in role", newName)
		}
		var clash models.Role
		if err := s.db.WithContext(ctx).Where("name = ?", newName).First(&clash).Error; err == nil {
			return nil, status.Errorf(codes.AlreadyExists, "role %q already exists", newName)
		} else if !errors.Is(err, gorm.ErrRecordNotFound) {
			return nil, grpcErr(err)
		}
	}
	if !renaming {
		if err := s.db.WithContext(ctx).Save(&role).Error; err != nil {
			return nil, grpcErr(err)
		}
		return toProtoRole(&role), nil
	}
	// Rename atomically: the role row, its bindings, and every other role's
	// includes move together (a crash mid-way leaves no dangling reference).
	if err := s.db.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		role.Name = newName
		if err := tx.Save(&role).Error; err != nil {
			return err
		}
		if err := tx.Model(&models.RoleBinding{}).Where("role_name = ?", name).Update("role_name", newName).Error; err != nil {
			return err
		}
		var others []models.Role
		if err := tx.Where("name <> ?", newName).Find(&others).Error; err != nil {
			return err
		}
		for i := range others {
			rewritten := false
			for j, inc := range others[i].Includes {
				if inc == name {
					others[i].Includes[j] = newName
					rewritten = true
				}
			}
			if rewritten {
				if err := tx.Save(&others[i]).Error; err != nil {
					return err
				}
			}
		}
		return nil
	}); err != nil {
		return nil, grpcErr(err)
	}
	return toProtoRole(&role), nil
}

// DeleteRole removes a custom role (and any bindings that reference it). It
// rejects built-in roles. A missing role returns NotFound.
func (s *Server) DeleteRole(ctx context.Context, req *dbpb.DeleteRoleRequest) (*emptypb.Empty, error) {
	name := req.GetName()
	if name == "" {
		return nil, status.Error(codes.InvalidArgument, "role name is required")
	}
	var role models.Role
	if err := s.db.WithContext(ctx).Where("name = ?", name).First(&role).Error; err != nil {
		if errors.Is(err, gorm.ErrRecordNotFound) {
			return nil, status.Error(codes.NotFound, "role not found")
		}
		return nil, grpcErr(err)
	}
	if role.BuiltIn {
		return nil, status.Errorf(codes.InvalidArgument, "role %q is built-in and cannot be deleted", name)
	}
	if err := s.db.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		if err := tx.Where("role_name = ?", name).Delete(&models.RoleBinding{}).Error; err != nil {
			return err
		}
		return tx.Delete(&role).Error
	}); err != nil {
		return nil, grpcErr(err)
	}
	return &emptypb.Empty{}, nil
}

// AddRoleBinding attaches a role to a principal. The binding carries no
// scope of its own (the role's pipeline_ids decide it). It is idempotent on
// (principal, role): adding a binding that already exists is a no-op that
// returns the existing binding.
func (s *Server) AddRoleBinding(ctx context.Context, req *dbpb.AddRoleBindingRequest) (*dbpb.RoleBinding, error) {
	if req.GetPrincipalKind() == "" {
		return nil, status.Error(codes.InvalidArgument, "principal_kind is required")
	}
	if req.GetPrincipalId() == "" {
		return nil, status.Error(codes.InvalidArgument, "principal_id is required")
	}
	if req.GetRoleName() == "" {
		return nil, status.Error(codes.InvalidArgument, "role_name is required")
	}
	origin, err := normalizeRoleBindingOrigin(req.GetOrigin())
	if err != nil {
		return nil, err
	}
	var existing models.RoleBinding
	if err := s.db.WithContext(ctx).
		Where("principal_kind = ? AND principal_id = ? AND role_name = ?",
			req.GetPrincipalKind(), req.GetPrincipalId(), req.GetRoleName()).
		First(&existing).Error; err == nil {
		return toProtoRoleBinding(&existing), nil // idempotent: already bound
	} else if !errors.Is(err, gorm.ErrRecordNotFound) {
		return nil, grpcErr(err)
	}
	binding := &models.RoleBinding{
		PrincipalKind: req.GetPrincipalKind(),
		PrincipalID:   req.GetPrincipalId(),
		RoleName:      req.GetRoleName(),
		Origin:        origin,
	}
	if err := s.db.WithContext(ctx).Create(binding).Error; err != nil {
		return nil, grpcErr(err)
	}
	return toProtoRoleBinding(binding), nil
}

// normalizeRolePipelineIDs validates and canonicalises a requested role
// pipeline scope: ids must be positive, duplicates collapse, and the result
// is sorted so equal scopes compare equal. An empty result means unscoped
// (platform-wide).
func normalizeRolePipelineIDs(ids []int64) ([]uint, error) {
	seen := map[uint]bool{}
	out := make([]uint, 0, len(ids))
	for _, id := range ids {
		if id <= 0 {
			return nil, status.Errorf(codes.InvalidArgument, "pipeline_ids must be positive, got %d", id)
		}
		if uid := uint(id); !seen[uid] {
			seen[uid] = true
			out = append(out, uid)
		}
	}
	sort.Slice(out, func(i, j int) bool { return out[i] < out[j] })
	return out, nil
}

// UpdateRoleBinding replaces a binding's principal and role wholesale. The
// binding's id and origin are preserved.
func (s *Server) UpdateRoleBinding(ctx context.Context, req *dbpb.UpdateRoleBindingRequest) (*dbpb.RoleBinding, error) {
	if req.GetId() == 0 {
		return nil, status.Error(codes.InvalidArgument, "binding id is required")
	}
	if req.GetPrincipalKind() == "" {
		return nil, status.Error(codes.InvalidArgument, "principal_kind is required")
	}
	if req.GetPrincipalId() == "" {
		return nil, status.Error(codes.InvalidArgument, "principal_id is required")
	}
	if req.GetRoleName() == "" {
		return nil, status.Error(codes.InvalidArgument, "role_name is required")
	}
	var binding models.RoleBinding
	if err := s.db.WithContext(ctx).First(&binding, req.GetId()).Error; err != nil {
		if errors.Is(err, gorm.ErrRecordNotFound) {
			return nil, status.Error(codes.NotFound, "binding not found")
		}
		return nil, grpcErr(err)
	}
	binding.PrincipalKind = req.GetPrincipalKind()
	binding.PrincipalID = req.GetPrincipalId()
	binding.RoleName = req.GetRoleName()
	if err := s.db.WithContext(ctx).Save(&binding).Error; err != nil {
		return nil, grpcErr(err)
	}
	return toProtoRoleBinding(&binding), nil
}

// normalizeRoleBindingOrigin settles a requested binding origin to its
// canonical spelling (F-28.5): empty/"manual" ⇒ "manual"; "scim_group" ⇒
// "scim_group"; anything else is InvalidArgument (typos must not mint a new
// provenance bucket the applicator won't recognise).
func normalizeRoleBindingOrigin(origin string) (string, error) {
	switch origin {
	case "", "manual":
		return "manual", nil
	case "scim_group":
		return "scim_group", nil
	default:
		return "", status.Errorf(codes.InvalidArgument, "unknown role binding origin: %q", origin)
	}
}

// ListRoleBindings returns role bindings, optionally filtered by principal
// kind, principal id, and/or role name.
func (s *Server) ListRoleBindings(ctx context.Context, req *dbpb.ListRoleBindingsRequest) (*dbpb.ListRoleBindingsResponse, error) {
	query := s.db.WithContext(ctx).Model(&models.RoleBinding{})
	if req.GetPrincipalKind() != "" {
		query = query.Where("principal_kind = ?", req.GetPrincipalKind())
	}
	if req.GetPrincipalId() != "" {
		query = query.Where("principal_id = ?", req.GetPrincipalId())
	}
	if req.GetRoleName() != "" {
		query = query.Where("role_name = ?", req.GetRoleName())
	}
	var bindings []models.RoleBinding
	if err := query.Order("id").Find(&bindings).Error; err != nil {
		return nil, grpcErr(err)
	}
	response := &dbpb.ListRoleBindingsResponse{}
	for i := range bindings {
		response.Bindings = append(response.Bindings, toProtoRoleBinding(&bindings[i]))
	}
	return response, nil
}

// DeleteRoleBinding removes a role binding by id. A missing binding returns
// NotFound.
func (s *Server) DeleteRoleBinding(ctx context.Context, req *dbpb.DeleteRoleBindingRequest) (*emptypb.Empty, error) {
	if req.GetId() == 0 {
		return nil, status.Error(codes.InvalidArgument, "binding id is required")
	}
	var binding models.RoleBinding
	if err := s.db.WithContext(ctx).First(&binding, req.GetId()).Error; err != nil {
		if errors.Is(err, gorm.ErrRecordNotFound) {
			return nil, status.Error(codes.NotFound, "binding not found")
		}
		return nil, grpcErr(err)
	}
	if err := s.db.WithContext(ctx).Delete(&binding).Error; err != nil {
		return nil, grpcErr(err)
	}
	return &emptypb.Empty{}, nil
}

// PublishRoleChange appends a "role_change" event to the shared event log: a
// signal to every API replica to invalidate its local authorization cache
// (F-14, F-23). The role/binding rows are persisted by the caller through the
// role/binding RPCs; this only appends the event so the other replicas see
// the change without a restart.
func (s *Server) PublishRoleChange(ctx context.Context, _ *dbpb.PublishRoleChangeRequest) (*dbpb.PublishEventResponse, error) {
	id, err := s.appendEvent(ctx, "role_change", "", "", map[string]any{})
	if err != nil {
		return nil, err
	}
	return &dbpb.PublishEventResponse{Id: id}, nil
}

// ---------------------------------------------------------------------------
// Approval groups (F-27)
// ---------------------------------------------------------------------------
//
// Approval groups are named sets of USERS that a pipeline's approval step can
// reference via an `approvers` entry of `group:<name>`. They are a set of
// PEOPLE, distinct from an F-14 Role (a set of PERMISSIONS). A group's
// EFFECTIVE membership at decision time is the union of its manually
// maintained members and every principal OBSERVED (by the API, via
// RecordObservedClaim) to carry the group's claim derivation (when set).
//
// The group ROWS are owned by the Database service so every API replica shares
// the same groups; the API resolves a gate's authorized set WHEN A DECISION
// ARRIVES and is the only place that authorizes (membership ∩ F-14
// permission). The quorum VOTE LEDGER (ApprovalVote rows) is also owned here:
// votes are appended, never rewritten, so a retried or re-entered gate recounts
// deterministically.

// CreateApprovalGroup creates a group. It rejects a name that collides with an
// existing group.
func (s *Server) CreateApprovalGroup(ctx context.Context, req *dbpb.CreateApprovalGroupRequest) (*dbpb.ApprovalGroup, error) {
	name := req.GetName()
	if name == "" {
		return nil, status.Error(codes.InvalidArgument, "group name is required")
	}
	var existing models.ApprovalGroup
	if err := s.db.WithContext(ctx).Where("name = ?", name).First(&existing).Error; err == nil {
		return nil, status.Errorf(codes.AlreadyExists, "approval group %q already exists", name)
	} else if !errors.Is(err, gorm.ErrRecordNotFound) {
		return nil, grpcErr(err)
	}
	group := &models.ApprovalGroup{
		Name:        name,
		Description: req.GetDescription(),
		Members:     nonNilStrings(req.GetMembers()),
		ClaimName:   req.GetClaimName(),
		ClaimValue:  req.GetClaimValue(),
	}
	if err := s.db.WithContext(ctx).Create(group).Error; err != nil {
		return nil, grpcErr(err)
	}
	return toProtoApprovalGroup(group), nil
}

// GetApprovalGroup retrieves a group by name.
func (s *Server) GetApprovalGroup(ctx context.Context, req *dbpb.GetApprovalGroupRequest) (*dbpb.ApprovalGroup, error) {
	name := req.GetName()
	if name == "" {
		return nil, status.Error(codes.InvalidArgument, "group name is required")
	}
	var group models.ApprovalGroup
	if err := s.db.WithContext(ctx).Where("name = ?", name).First(&group).Error; err != nil {
		if errors.Is(err, gorm.ErrRecordNotFound) {
			return nil, status.Error(codes.NotFound, "approval group not found")
		}
		return nil, grpcErr(err)
	}
	return toProtoApprovalGroup(&group), nil
}

// ListApprovalGroups returns all groups, ordered by name.
func (s *Server) ListApprovalGroups(ctx context.Context, _ *dbpb.ListApprovalGroupsRequest) (*dbpb.ListApprovalGroupsResponse, error) {
	var groups []models.ApprovalGroup
	if err := s.db.WithContext(ctx).Order("name").Find(&groups).Error; err != nil {
		return nil, grpcErr(err)
	}
	response := &dbpb.ListApprovalGroupsResponse{}
	for i := range groups {
		response.Groups = append(response.Groups, toProtoApprovalGroup(&groups[i]))
	}
	return response, nil
}

// UpdateApprovalGroup edits a group. Only the fields set on the request are
// changed: an empty description leaves the existing description unchanged;
// claim_name/claim_value are replaced only when BOTH are present (neither
// present leaves the derivation unchanged; both present — even empty —
// replaces it); members are replaced only when members_present is true.
func (s *Server) UpdateApprovalGroup(ctx context.Context, req *dbpb.UpdateApprovalGroupRequest) (*dbpb.ApprovalGroup, error) {
	name := req.GetName()
	if name == "" {
		return nil, status.Error(codes.InvalidArgument, "group name is required")
	}
	var group models.ApprovalGroup
	if err := s.db.WithContext(ctx).Where("name = ?", name).First(&group).Error; err != nil {
		if errors.Is(err, gorm.ErrRecordNotFound) {
			return nil, status.Error(codes.NotFound, "approval group not found")
		}
		return nil, grpcErr(err)
	}
	if req.GetDescription() != "" {
		group.Description = req.GetDescription()
	}
	// The claim derivation is replaced whenever EITHER field is present on the
	// request (setting both to empty clears it; leaving both empty leaves the
	// existing derivation unchanged).
	if req.GetClaimName() != "" || req.GetClaimValue() != "" {
		group.ClaimName = req.GetClaimName()
		group.ClaimValue = req.GetClaimValue()
	}
	if req.GetMembersPresent() {
		group.Members = nonNilStrings(req.GetMembers())
	}
	if err := s.saveApprovalGroupColumns(ctx, &group); err != nil {
		return nil, err
	}
	return toProtoApprovalGroup(&group), nil
}

// DeleteApprovalGroup removes a group. Deleting a group does NOT retroactively
// affect gates already awaiting approval: the gate stores the REFERENCE
// (`group:name`), and a reference to a nonexistent group simply contributes no
// members at decision time (the gate falls back to its other references and
// the F-14 permission).
func (s *Server) DeleteApprovalGroup(ctx context.Context, req *dbpb.DeleteApprovalGroupRequest) (*emptypb.Empty, error) {
	name := req.GetName()
	if name == "" {
		return nil, status.Error(codes.InvalidArgument, "group name is required")
	}
	var group models.ApprovalGroup
	if err := s.db.WithContext(ctx).Where("name = ?", name).First(&group).Error; err != nil {
		if errors.Is(err, gorm.ErrRecordNotFound) {
			return nil, status.Error(codes.NotFound, "approval group not found")
		}
		return nil, grpcErr(err)
	}
	if err := s.db.WithContext(ctx).Delete(&group).Error; err != nil {
		return nil, grpcErr(err)
	}
	return &emptypb.Empty{}, nil
}

// AddApprovalGroupMember atomically adds a single member to a group's member
// list (idempotent: adding a member already present is a no-op). The mutation
// loads the row, mutates the slice, and saves it INSIDE a transaction so two
// concurrent adds cannot lose one (lost-update protection for the JSON column).
func (s *Server) AddApprovalGroupMember(ctx context.Context, req *dbpb.AddApprovalGroupMemberRequest) (*dbpb.ApprovalGroup, error) {
	name := req.GetName()
	if name == "" {
		return nil, status.Error(codes.InvalidArgument, "group name is required")
	}
	if req.GetMember() == "" {
		return nil, status.Error(codes.InvalidArgument, "member is required")
	}
	var group models.ApprovalGroup
	if err := s.db.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		if err := tx.Clauses(clause.Locking{Strength: "UPDATE"}).Where("name = ?", name).First(&group).Error; err != nil {
			return err
		}
		found := false
		for _, m := range group.Members {
			if m == req.GetMember() {
				found = true
				break
			}
		}
		if !found {
			group.Members = append(nonNilStrings(group.Members), req.GetMember())
			if err := saveApprovalGroupColumnsTx(tx, &group); err != nil {
				return err
			}
		}
		return nil
	}); err != nil {
		if errors.Is(err, gorm.ErrRecordNotFound) {
			return nil, status.Error(codes.NotFound, "approval group not found")
		}
		return nil, grpcErr(err)
	}
	return toProtoApprovalGroup(&group), nil
}

// RemoveApprovalGroupMember atomically removes a single member from a group's
// member list (idempotent: removing an absent member is a no-op). Transactional
// like AddApprovalGroupMember.
func (s *Server) RemoveApprovalGroupMember(ctx context.Context, req *dbpb.RemoveApprovalGroupMemberRequest) (*dbpb.ApprovalGroup, error) {
	name := req.GetName()
	if name == "" {
		return nil, status.Error(codes.InvalidArgument, "group name is required")
	}
	if req.GetMember() == "" {
		return nil, status.Error(codes.InvalidArgument, "member is required")
	}
	var group models.ApprovalGroup
	if err := s.db.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		if err := tx.Clauses(clause.Locking{Strength: "UPDATE"}).Where("name = ?", name).First(&group).Error; err != nil {
			return err
		}
		out := make([]string, 0, len(group.Members))
		for _, m := range group.Members {
			if m != req.GetMember() {
				out = append(out, m)
			}
		}
		group.Members = out
		return saveApprovalGroupColumnsTx(tx, &group)
	}); err != nil {
		if errors.Is(err, gorm.ErrRecordNotFound) {
			return nil, status.Error(codes.NotFound, "approval group not found")
		}
		return nil, grpcErr(err)
	}
	return toProtoApprovalGroup(&group), nil
}

// EffectiveApprovalGroupMembers returns a group's EFFECTIVE membership: its
// manual members UNION every principal observed to carry the group's claim
// derivation (when set). Deduplicated.
func (s *Server) EffectiveApprovalGroupMembers(ctx context.Context, req *dbpb.EffectiveApprovalGroupMembersRequest) (*dbpb.EffectiveApprovalGroupMembersResponse, error) {
	name := req.GetName()
	if name == "" {
		return nil, status.Error(codes.InvalidArgument, "group name is required")
	}
	var group models.ApprovalGroup
	if err := s.db.WithContext(ctx).Where("name = ?", name).First(&group).Error; err != nil {
		if errors.Is(err, gorm.ErrRecordNotFound) {
			return nil, status.Error(codes.NotFound, "approval group not found")
		}
		return nil, grpcErr(err)
	}
	set := make(map[string]struct{}, len(group.Members))
	for _, m := range group.Members {
		set[m] = struct{}{}
	}
	if group.ClaimName != "" && group.ClaimValue != "" {
		var principals []string
		if err := s.db.WithContext(ctx).
			Model(&models.ObservedClaim{}).
			Where("claim_name = ? AND claim_value = ?", group.ClaimName, group.ClaimValue).
			Distinct().Pluck("principal_subject", &principals).Error; err != nil {
			return nil, grpcErr(err)
		}
		for _, p := range principals {
			set[p] = struct{}{}
		}
	}
	members := make([]string, 0, len(set))
	for m := range set {
		members = append(members, m)
	}
	sort.Strings(members)
	return &dbpb.EffectiveApprovalGroupMembersResponse{Members: members}, nil
}

// RecordObservedClaim records that a principal presented a token bearing a
// (claim, value) pair (F-27 claim-derived membership). Idempotent on
// (principal, claim, value).
func (s *Server) RecordObservedClaim(ctx context.Context, req *dbpb.RecordObservedClaimRequest) (*emptypb.Empty, error) {
	subject := req.GetPrincipalSubject()
	claimName := req.GetClaimName()
	claimValue := req.GetClaimValue()
	if subject == "" || claimName == "" || claimValue == "" {
		return nil, status.Error(codes.InvalidArgument, "principal_subject, claim_name, and claim_value are required")
	}
	var existing models.ObservedClaim
	err := s.db.WithContext(ctx).
		Where("principal_subject = ? AND claim_name = ? AND claim_value = ?", subject, claimName, claimValue).
		First(&existing).Error
	if err == nil {
		return &emptypb.Empty{}, nil // idempotent: already observed
	} else if !errors.Is(err, gorm.ErrRecordNotFound) {
		return nil, grpcErr(err)
	}
	claim := &models.ObservedClaim{
		PrincipalSubject: subject,
		ClaimName:        claimName,
		ClaimValue:       claimValue,
	}
	if err := s.db.WithContext(ctx).Create(claim).Error; err != nil {
		return nil, grpcErr(err)
	}
	return &emptypb.Empty{}, nil
}

// ObservedClaimsFor returns the distinct claim VALUES observed for a
// principal's subject under a claim name (F-27). The API uses it to enrich the
// deciding actor's effective role set with claim-mapped roles.
func (s *Server) ObservedClaimsFor(ctx context.Context, req *dbpb.ObservedClaimsForRequest) (*dbpb.ObservedClaimsForResponse, error) {
	subject := req.GetPrincipalSubject()
	claimName := req.GetClaimName()
	if subject == "" || claimName == "" {
		return nil, status.Error(codes.InvalidArgument, "principal_subject and claim_name are required")
	}
	var values []string
	if err := s.db.WithContext(ctx).
		Model(&models.ObservedClaim{}).
		Where("principal_subject = ? AND claim_name = ?", subject, claimName).
		Distinct().Pluck("claim_value", &values).Error; err != nil {
		return nil, grpcErr(err)
	}
	return &dbpb.ObservedClaimsForResponse{Values: values}, nil
}

// CastApprovalVote casts (records) a vote on a job's approval gate (F-27
// quorum) and returns the gate's ledger. Recording is idempotent on
// (job, step, attempt, actor): casting the SAME decision again is a no-op,
// FLIPPING one's vote supersedes the prior row (still counted once). The vote
// is only recorded while the job is STILL awaiting approval (conditional, like
// ResolveApproval), so a late vote on a resolved gate is refused.
func (s *Server) CastApprovalVote(ctx context.Context, req *dbpb.CastApprovalVoteRequest) (*dbpb.CastApprovalVoteResponse, error) {
	if req.GetJobId() == 0 {
		return nil, status.Error(codes.InvalidArgument, "job_id is required")
	}
	if req.GetActor() == "" {
		return nil, status.Error(codes.InvalidArgument, "actor is required")
	}
	if req.GetDecision() != "approved" && req.GetDecision() != "rejected" {
		return nil, status.Error(codes.InvalidArgument, "decision must be \"approved\" or \"rejected\"")
	}
	at := time.Now().UTC()
	recorded := false
	err := s.db.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		// Conditional on the job still being awaiting approval: a late vote on a
		// resolved (or cancelled) gate is refused.
		var job models.Job
		if err := tx.Where("id = ? AND status = ?", req.GetJobId(), models.JobStatusAwaitingApproval).First(&job).Error; err != nil {
			return err
		}
		// Idempotency: if the actor has ALREADY cast this SAME decision on this
		// gate, the vote is a no-op (recorded stays false, nothing is written).
		var existing models.ApprovalVote
		priorErr := tx.Where("job_id = ? AND step = ? AND attempt = ? AND actor = ?",
			job.ID, req.GetStep(), req.GetAttempt(), req.GetActor()).
			First(&existing).Error
		if priorErr == nil && existing.Decision == req.GetDecision() {
			return nil // no-op
		}
		if priorErr != nil && !errors.Is(priorErr, gorm.ErrRecordNotFound) {
			return priorErr
		}
		// Otherwise INSERT (fresh vote) or SUPERSEDE (flipping the actor's prior
		// vote): delete the prior row (if any) and write the new one. Still
		// counted once per actor.
		if priorErr == nil {
			if err := tx.Delete(&existing).Error; err != nil {
				return err
			}
		}
		vote := models.ApprovalVote{
			JobID:    job.ID,
			Step:     req.GetStep(),
			Attempt:  req.GetAttempt(),
			Actor:    req.GetActor(),
			Decision: req.GetDecision(),
			At:       at,
		}
		if err := tx.Create(&vote).Error; err != nil {
			return err
		}
		recorded = true
		return nil
	})
	if err != nil {
		if errors.Is(err, gorm.ErrRecordNotFound) {
			// The job is no longer awaiting approval: refuse the vote (but still
			// return the current ledger so the caller can see the state).
			return s.approvalVoteLedger(ctx, req.GetJobId(), req.GetStep(), req.GetAttempt(), false)
		}
		return nil, grpcErr(err)
	}
	return s.approvalVoteLedger(ctx, req.GetJobId(), req.GetStep(), req.GetAttempt(), recorded)
}

// approvalVoteLedger returns the gate's CURRENT ledger (latest attempt, this
// step): every distinct actor's latest vote, as proto ApprovalVote rows.
func (s *Server) approvalVoteLedger(ctx context.Context, jobID int64, step string, attempt int32, recorded bool) (*dbpb.CastApprovalVoteResponse, error) {
	var votes []models.ApprovalVote
	if err := s.db.WithContext(ctx).
		Where("job_id = ? AND step = ? AND attempt = ?", uint(jobID), step, attempt).
		Order("id").Find(&votes).Error; err != nil {
		return nil, grpcErr(err)
	}
	response := &dbpb.CastApprovalVoteResponse{Recorded: recorded}
	for i := range votes {
		response.Votes = append(response.Votes, toProtoApprovalVote(&votes[i]))
	}
	return response, nil
}

// ListApprovalVotes returns the quorum ledger of a job's CURRENT gate (F-27):
// the distinct actors and their latest votes (latest attempt, this step). The
// scheduler uses it to populate the job's REST view (approval_votes) so the UI
// can show quorum progress.
func (s *Server) ListApprovalVotes(ctx context.Context, req *dbpb.ListApprovalVotesRequest) (*dbpb.ListApprovalVotesResponse, error) {
	if req.GetJobId() == 0 {
		return nil, status.Error(codes.InvalidArgument, "job_id is required")
	}
	var votes []models.ApprovalVote
	if err := s.db.WithContext(ctx).
		Where("job_id = ? AND step = ? AND attempt = ?", req.GetJobId(), req.GetStep(), req.GetAttempt()).
		Order("id").Find(&votes).Error; err != nil {
		return nil, grpcErr(err)
	}
	response := &dbpb.ListApprovalVotesResponse{}
	for i := range votes {
		response.Votes = append(response.Votes, toProtoApprovalVote(&votes[i]))
	}
	return response, nil
}

// saveApprovalGroupColumns persists the mutable columns of a group (description,
// claim derivation, members) via a Select patch so the JSON-serializer Members
// column round-trips.
func (s *Server) saveApprovalGroupColumns(ctx context.Context, group *models.ApprovalGroup) error {
	return s.db.WithContext(ctx).
		Model(&models.ApprovalGroup{}).
		Where("id = ?", group.ID).
		Select("Description", "ClaimName", "ClaimValue", "Members").
		Updates(group).Error
}

// saveApprovalGroupColumnsTx is saveApprovalGroupColumns on an explicit
// transaction (used by the atomic member add/remove).
func saveApprovalGroupColumnsTx(tx *gorm.DB, group *models.ApprovalGroup) error {
	return tx.Model(&models.ApprovalGroup{}).
		Where("id = ?", group.ID).
		Select("Description", "ClaimName", "ClaimValue", "Members").
		Updates(group).Error
}

// ---------------------------------------------------------------------------
// IdP groups (F-28.5)
// ---------------------------------------------------------------------------
//
// SCIM groups synced from the corporate directory. Membership values are
// OPAQUE: whatever the provider sends is stored verbatim (assumed to be the
// user's external_id, but not guaranteed) and is never validated against the
// user directory at write time — unknown or departed members degrade
// gracefully (the ApprovalGroup.Members spirit, F-27). Groups are
// hard-deletable (CASCADE their junction rows); recreation is legal. Listing
// narrowing is SERVER-SIDE (generic equality predicates, cf.
// idpUserListingQuery): callers receive only matching rows.

// idpGroupColumnRule describes one pushdown-capable predicate of a group
// listing: its NAME and HOW it constrains the query.
type idpGroupColumnRule struct {
	// column is the groups-table column constrained by an equality predicate
	// (empty for relational predicates).
	column string
	// relationSQL is the EXISTS-subquery fragment for RELATIONAL predicates
	// (evaluated against the junction table; empty for column predicates).
	relationSQL string
}

// idpGroupPushdownAttributes closes the generic equality algebra for group
// listings (F-28.5): the finite set of attributes a ListGroups predicate may
// constrain. Deliberately FINITE — an unknown attribute is InvalidArgument,
// so typos fail loudly instead of silently widening the scan.
var idpGroupPushdownAttributes = map[string]idpGroupColumnRule{
	"display_name": {column: "display_name"},
	// external_id: the corporate directory's group identifier (CREATE-ONLY,
	// immutable after — the re-correlation key, cf. the user's external_id).
	"external_id": {column: "external_id"},
	// members_value: "the group HAS a member with this verbatim value" — a
	// relational predicate spliced as an indexed sub-query on the junction
	// table (whose name is PINNED by IDPGroupMember.TableName, avoiding any
	// reliance on GORM's inference for the outer table). Reverse membership
	// is equally an index lookup on value.
	"members_value": {relationSQL: "id IN (SELECT group_id FROM idp_group_member WHERE value = ?)"},
}

// idpGroupParseID narrows a request's group id to its numeric form. Zero is
// the proto3 "unset" sentinel and is rejected.
func idpGroupParseID(field string, id int64) (uint, error) {
	if id <= 0 {
		return 0, status.Errorf(codes.InvalidArgument, "%s must be a positive id", field)
	}
	return uint(id), nil
}

// idpGroupLoadByID fetches a group by id (NotFound when absent).
func (s *Server) idpGroupLoadByID(ctx context.Context, id uint) (*models.IDPGroup, error) {
	var group models.IDPGroup
	if err := s.db.WithContext(ctx).First(&group, id).Error; err != nil {
		if errors.Is(err, gorm.ErrRecordNotFound) {
			return nil, status.Errorf(codes.NotFound, "group %d not found", id)
		}
		return nil, grpcErr(err)
	}
	return &group, nil
}

// idpGroupUpsertMembership swaps a group's junction rows for the given
// DISTINCT verbatim values inside tx (order-preserving by value). Returns the
// new membership. Deduplication is APPLICATION-side (the composite unique
// index is the durability floor).
func idpGroupUpsertMembership(tx *gorm.DB, ctx context.Context, groupID uint, values []string) ([]*models.IDPGroupMember, error) {
	distinct := make([]string, 0, len(values))
	seen := make(map[string]bool, len(values))
	for _, v := range values {
		v = strings.TrimSpace(v)
		if v == "" || seen[v] {
			continue
		}
		seen[v] = true
		distinct = append(distinct, v)
	}
	if len(distinct) > 0 {
		rows := make([]*models.IDPGroupMember, 0, len(distinct))
		for _, v := range distinct {
			rows = append(rows, &models.IDPGroupMember{GroupID: groupID, Value: v})
		}
		if err := tx.WithContext(ctx).Clauses(clause.OnConflict{DoNothing: true}).Create(&rows).Error; err != nil {
			return nil, err
		}
	}
	var members []*models.IDPGroupMember
	if err := tx.WithContext(ctx).Where("group_id = ?", groupID).Order("id").Find(&members).Error; err != nil {
		return nil, err
	}
	return members, nil
}

// toProtoIDPGroup renders a group (WITH its membership, loaded eagerly) as
// its Database-service form.
func toProtoIDPGroup(group *models.IDPGroup) *dbpb.IDPGroup {
	out := &dbpb.IDPGroup{
		Id:          int64(group.ID),
		DisplayName: group.DisplayName,
		Description: group.Description,
		ExternalId:  group.ExternalID,
		CreatedAt:   timestamppb.New(group.CreatedAt),
		UpdatedAt:   timestamppb.New(group.UpdatedAt),
	}
	for _, m := range group.Members {
		out.MemberValues = append(out.MemberValues, m.Value)
	}
	return out
}

// CreateGroup creates a group with an initial (possibly empty) membership.
// Duplicate display names are LEGAL (ruling 4 — departments share names);
// membership values are applied verbatim and deduplicated.
func (s *Server) CreateGroup(ctx context.Context, req *dbpb.CreateGroupRequest) (*dbpb.IDPGroup, error) {
	group := &models.IDPGroup{
		DisplayName: strings.TrimSpace(req.GetDisplayName()),
		Description: req.GetDescription(),
		ExternalID:  strings.TrimSpace(req.GetExternalId()),
	}
	err := s.db.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		if err := tx.Create(group).Error; err != nil {
			return err
		}
		members, err := idpGroupUpsertMembership(tx, ctx, group.ID, req.GetMemberValues())
		if err != nil {
			return err
		}
		group.Members = members
		return nil
	})
	if err != nil {
		return nil, grpcErr(err)
	}
	return toProtoIDPGroup(group), nil
}

// GetGroup fetches a group (with its membership) by id.
func (s *Server) GetGroup(ctx context.Context, req *dbpb.GetGroupRequest) (*dbpb.IDPGroup, error) {
	id, err := idpGroupParseID("id", req.GetId())
	if err != nil {
		return nil, err
	}
	group, err := s.idpGroupLoadByID(ctx, id)
	if err != nil {
		return nil, err
	}
	if err := s.db.WithContext(ctx).Where("group_id = ?", id).Order("id").Find(&group.Members).Error; err != nil {
		return nil, grpcErr(err)
	}
	return toProtoIDPGroup(group), nil
}

// idpGroupListingQuery builds the CONDITIONAL query for group listings: the
// generic equality predicates EVALUATED HERE (server-side pushdown — callers
// deal only with matching rows, so the transfer scales with the answer, not
// the population; F-28.5 ruling 5). String predicates honour the predicate's
// case sensitivity (loose/casefolded by default — directory convention);
// relational predicates splice their sub-query fragment with the compared
// value.
func (s *Server) idpGroupListingQuery(ctx context.Context, req *dbpb.ListGroupsRequest) (*gorm.DB, error) {
	query := s.db.WithContext(ctx).Model(&models.IDPGroup{})
	for _, pred := range req.GetGenericPredicate() {
		rule, ok := idpGroupPushdownAttributes[pred.GetAttribute()]
		if !ok {
			return nil, status.Errorf(codes.InvalidArgument, "unknown group filter attribute: %q", pred.GetAttribute())
		}
		switch {
		case rule.relationSQL != "":
			// Relational predicate: splice the sub-query fragment with the
			// compared value. Loose (casefolded) matching lowers the VALUE
			// side — portable across SQLite and PostgreSQL (COLLATE NOCASE
			// is SQLite-only and would not travel). Exactly one "?" in the
			// fragment.
			sqlFragment := rule.relationSQL
			if !pred.GetCaseSensitive() {
				sqlFragment = strings.Replace(sqlFragment, "value = ?", "LOWER(value) = LOWER(?)", 1)
			}
			query = query.Where(clause.Expr{SQL: sqlFragment, Vars: []any{pred.GetValue()}})
		default:
			if pred.GetCaseSensitive() {
				query = query.Where(rule.column+" = ?", pred.GetValue())
			} else {
				query = query.Where("LOWER("+rule.column+") = LOWER(?)", pred.GetValue())
			}
		}
	}
	return query, nil
}

// ListGroups returns groups ORDERED BY ID, narrowed by the request's
// predicates (see idpGroupListingQuery).
func (s *Server) ListGroups(ctx context.Context, req *dbpb.ListGroupsRequest) (*dbpb.ListGroupsResponse, error) {
	query, err := s.idpGroupListingQuery(ctx, req)
	if err != nil {
		return nil, err
	}
	var groups []models.IDPGroup
	if err := query.Preload("Members", func(db *gorm.DB) *gorm.DB { return db.Order("id") }).
		Order("id").Find(&groups).Error; err != nil {
		return nil, grpcErr(err)
	}
	response := &dbpb.ListGroupsResponse{}
	for i := range groups {
		response.Groups = append(response.Groups, toProtoIDPGroup(&groups[i]))
	}
	return response, nil
}

// ReplaceGroup DEFINITELY replaces a group's attributes and its ENTIRE
// membership (PUT semantics): display_name/description are set to the
// supplied values (omitted means ""); the membership is swapped for
// member_values wholesale (omitted/empty means EMPTY). Atomic in a
// transaction.
func (s *Server) ReplaceGroup(ctx context.Context, req *dbpb.ReplaceGroupRequest) (*dbpb.IDPGroup, error) {
	id, err := idpGroupParseID("id", req.GetId())
	if err != nil {
		return nil, err
	}
	displayName := strings.TrimSpace(req.GetDisplayName())
	description := req.GetDescription()
	postedExternalID := strings.TrimSpace(req.GetExternalId())
	values := req.GetMemberValues()
	if err := s.db.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		var existing models.IDPGroup
		if err := tx.First(&existing, id).Error; err != nil {
			if errors.Is(err, gorm.ErrRecordNotFound) {
				return status.Errorf(codes.NotFound, "group %d not found", id)
			}
			return err
		}
		// external_id is IMMUTABLE (the provider's group identity is stable
		// for the group's life): altering it is InvalidArgument; equal-or-
		// absent is a no-op (cf. the user's sticky externalId, F-28.4).
		if postedExternalID != "" && postedExternalID != existing.ExternalID {
			return status.Error(codes.InvalidArgument, "external_id is immutable")
		}
		// Definite attribute replace: Select forces the columns even when
		// their values are the zero value (PUT semantics — omitted means "").
		if err := tx.Model(&models.IDPGroup{}).
			Where("id = ?", id).
			Select("DisplayName", "Description").
			Updates(models.IDPGroup{DisplayName: displayName, Description: description}).Error; err != nil {
			return err
		}
		if err := tx.Where("group_id = ?", id).Delete(&models.IDPGroupMember{}).Error; err != nil {
			return err
		}
		_, err := idpGroupUpsertMembership(tx, ctx, id, values)
		return err
	}); err != nil {
		return nil, grpcErr(err)
	}
	// Reload the definitive row (post-transaction timestamps + membership)
	// for the response.
	final, err := s.idpGroupLoadByID(ctx, id)
	if err != nil {
		return nil, err
	}
	if err := s.db.WithContext(ctx).Where("group_id = ?", id).Order("id").Find(&final.Members).Error; err != nil {
		return nil, grpcErr(err)
	}
	return toProtoIDPGroup(final), nil
}

// PatchGroupMembers atomically adds and/or removes membership values
// (transactional junction-row mutation, not an IdP-side read-modify-write).
// Adds are idempotent (present value: no-op); removes are idempotent (absent
// value: no-op). Values are applied verbatim.
func (s *Server) PatchGroupMembers(ctx context.Context, req *dbpb.PatchGroupMembersRequest) (*dbpb.IDPGroup, error) {
	id, err := idpGroupParseID("id", req.GetId())
	if err != nil {
		return nil, err
	}
	add := make([]string, 0, len(req.GetAdd()))
	remove := make([]string, 0, len(req.GetRemove()))
	seenAdd := make(map[string]bool)
	for _, v := range req.GetAdd() {
		v = strings.TrimSpace(v)
		if v != "" && !seenAdd[v] {
			seenAdd[v] = true
			add = append(add, v)
		}
	}
	seenRem := make(map[string]bool)
	for _, v := range req.GetRemove() {
		v = strings.TrimSpace(v)
		if v != "" && !seenRem[v] {
			seenRem[v] = true
			remove = append(remove, v)
		}
	}
	if len(add)+len(remove) == 0 {
		return nil, status.Error(codes.InvalidArgument, "nothing to patch: supply at least one add or remove value")
	}
	if err := s.db.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		var existing models.IDPGroup
		if err := tx.First(&existing, id).Error; err != nil {
			if errors.Is(err, gorm.ErrRecordNotFound) {
				return status.Errorf(codes.NotFound, "group %d not found", id)
			}
			return err
		}
		if len(remove) > 0 {
			if err := tx.Where("group_id = ? AND value IN (?)", id, remove).Delete(&models.IDPGroupMember{}).Error; err != nil {
				return err
			}
		}
		if len(add) > 0 {
			rows := make([]*models.IDPGroupMember, 0, len(add))
			for _, v := range add {
				rows = append(rows, &models.IDPGroupMember{GroupID: id, Value: v})
			}
			if err := tx.Clauses(clause.OnConflict{DoNothing: true}).Create(&rows).Error; err != nil {
				return err
			}
		}
		return nil
	}); err != nil {
		return nil, grpcErr(err)
	}
	return s.GetGroup(ctx, &dbpb.GetGroupRequest{Id: req.GetId()})
}

// DeleteGroup hard-deletes a group together with its membership rows. Groups
// are recreatable — no tombstone machinery (contrast with users, F-28.3).
// The junction cleanup is EXPLICIT (inside the transaction) rather than
// delegated to the ON DELETE CASCADE DDL: SQLite enforces foreign keys only
// when the per-connection pragma is on, so the explicit delete is the
// portable guarantee (the DDL constraint remains as defence in depth).
func (s *Server) DeleteGroup(ctx context.Context, req *dbpb.DeleteGroupRequest) (*emptypb.Empty, error) {
	id, err := idpGroupParseID("id", req.GetId())
	if err != nil {
		return nil, err
	}
	var res *gorm.DB
	if err := s.db.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		if err := tx.Where("group_id = ?", id).Delete(&models.IDPGroupMember{}).Error; err != nil {
			return err
		}
		res = tx.Delete(&models.IDPGroup{}, id)
		return res.Error
	}); err != nil {
		return nil, grpcErr(err)
	}
	if res.RowsAffected == 0 {
		return nil, status.Errorf(codes.NotFound, "group %d not found", id)
	}
	return &emptypb.Empty{}, nil
}

// ---------------------------------------------------------------------------
// Audit log (F-15)
// ---------------------------------------------------------------------------

// defaultAuditListLimit bounds a ListAuditEvents call when the request sets
// no limit.
const defaultAuditListLimit = 100

// AppendAuditEvent appends one audit event to the append-only audit log
// (F-15). The log has no update or delete path: past events are immutable
// (they are only ever pruned by age, via PruneAuditEvents, which is a
// retention policy, not an edit). The caller (the API) is responsible for
// redacting secret values from old_value/new_value before calling; the
// database service stores the values opaquely.
func (s *Server) AppendAuditEvent(ctx context.Context, req *dbpb.AppendAuditEventRequest) (*dbpb.AuditEvent, error) {
	if req.GetAction() == "" {
		return nil, status.Error(codes.InvalidArgument, "action is required")
	}
	if req.GetActor() == "" {
		return nil, status.Error(codes.InvalidArgument, "actor is required")
	}
	event := &models.AuditEvent{
		Actor:      req.GetActor(),
		ActorKind:  req.GetActorKind(),
		Action:     req.GetAction(),
		TargetKind: req.GetTargetKind(),
		TargetID:   req.GetTargetId(),
		TargetName: req.GetTargetName(),
		Outcome:    req.GetOutcome(),
		SourceIP:   req.GetSourceIp(),
		OldValue:   req.GetOldValue(),
		NewValue:   req.GetNewValue(),
		Details:    req.GetDetails(),
	}
	if req.GetPipelineId() > 0 {
		event.PipelineID = uint(req.GetPipelineId())
	}
	if req.GetRunId() > 0 {
		event.RunID = uint(req.GetRunId())
	}
	if err := s.db.WithContext(ctx).Create(event).Error; err != nil {
		return nil, grpcErr(err)
	}
	return toProtoAuditEvent(event), nil
}

// ListAuditEvents returns audit events (F-15), optionally filtered by actor,
// action, target kind, target id, pipeline, and a time range (created_at
// within [from, to)), most recent first, up to limit. This is how the UI's
// audit view (GET /api/audit) queries the log.
func (s *Server) ListAuditEvents(ctx context.Context, req *dbpb.ListAuditEventsRequest) (*dbpb.ListAuditEventsResponse, error) {
	limit := int(req.GetLimit())
	if limit <= 0 {
		limit = defaultAuditListLimit
	}
	query := s.db.WithContext(ctx).Model(&models.AuditEvent{})
	if req.GetActor() != "" {
		query = query.Where("actor = ?", req.GetActor())
	}
	if req.GetAction() != "" {
		query = query.Where("action = ?", req.GetAction())
	}
	if req.GetTargetKind() != "" {
		query = query.Where("target_kind = ?", req.GetTargetKind())
	}
	if req.GetTargetId() != "" {
		query = query.Where("target_id = ?", req.GetTargetId())
	}
	if req.GetPipelineId() > 0 {
		query = query.Where("pipeline_id = ?", req.GetPipelineId())
	}
	// STORAGE-ZONE BOUND (timestamp standard, 2026-11-05): created_at is
	// stored in UTC (see database.Open's NowFunc pin), and the pure-Go
	// sqlite driver (modernc.org/sqlite via glebarez) compares DATETIME
	// operands LEXICALLY — so a bound must be encoded in the SAME zone as
	// the stored values or past-bound predicates invert (mixed-zone
	// comparison verified to yield wrong orderings; the five "pre-existing"
	// audit test failures were exactly this). ts.AsTime() is already UTC;
	// the explicit .UTC() documents the invariant. Legacy rows written
	// before the standard (local-encoded) transition harmlessly toward
	// inclusion.
	if ts := req.GetFrom(); ts != nil {
		query = query.Where("created_at >= ?", ts.AsTime().UTC())
	}
	if ts := req.GetTo(); ts != nil {
		query = query.Where("created_at < ?", ts.AsTime().UTC())
	}
	var events []models.AuditEvent
	if err := query.Order("id DESC").Limit(limit).Find(&events).Error; err != nil {
		return nil, grpcErr(err)
	}
	response := &dbpb.ListAuditEventsResponse{}
	for i := range events {
		response.Events = append(response.Events, toProtoAuditEvent(&events[i]))
	}
	return response, nil
}

// PruneAuditEvents deletes audit events older than the given instant (F-15).
// The API's retention config (audit.retention) drives it: the API prunes
// periodically so the table does not grow without bound. Pruning is a
// retention policy, not an edit: it only drops whole old entries, never
// changes one.
func (s *Server) PruneAuditEvents(ctx context.Context, req *dbpb.PruneAuditEventsRequest) (*dbpb.PruneAuditEventsResponse, error) {
	query := s.db.WithContext(ctx).Model(&models.AuditEvent{})
	if ts := req.GetCreatedBefore(); ts != nil {
		// .UTC(): storage-zone bound — created_at is stored UTC (timestamp
		// standard; see ListAuditEvents' annotation for the driver quirk).
		query = query.Where("created_at < ?", ts.AsTime().UTC())
	}
	result := query.Delete(&models.AuditEvent{})
	if result.Error != nil {
		return nil, grpcErr(result.Error)
	}
	return &dbpb.PruneAuditEventsResponse{Pruned: result.RowsAffected}, nil
}

// toProtoAuditEvent converts a model AuditEvent into its proto form.
func toProtoAuditEvent(event *models.AuditEvent) *dbpb.AuditEvent {
	out := &dbpb.AuditEvent{
		Id:         int64(event.ID),
		Actor:      event.Actor,
		ActorKind:  event.ActorKind,
		Action:     event.Action,
		TargetKind: event.TargetKind,
		TargetId:   event.TargetID,
		TargetName: event.TargetName,
		Outcome:    event.Outcome,
		SourceIp:   event.SourceIP,
		OldValue:   event.OldValue,
		NewValue:   event.NewValue,
		Details:    event.Details,
		CreatedAt:  timestamppb.New(event.CreatedAt),
	}
	if event.PipelineID > 0 {
		out.PipelineId = int64(event.PipelineID)
	}
	if event.RunID > 0 {
		out.RunId = int64(event.RunID)
	}
	return out
}

// toProtoRole renders a role as its Database-service form.
func toProtoRole(role *models.Role) *dbpb.Role {
	return &dbpb.Role{
		Id:          int64(role.ID),
		Name:        role.Name,
		Description: role.Description,
		BuiltIn:     role.BuiltIn,
		Permissions: nonNilStrings(role.Permissions),
		Includes:    nonNilStrings(role.Includes),
		PipelineIds: int64sFromUint(normalizeStoredPipelineIDs(role.PipelineIDs)),
		CreatedAt:   timestamppb.New(role.CreatedAt),
		UpdatedAt:   timestamppb.New(role.UpdatedAt),
	}
}

// normalizeStoredPipelineIDs canonicalises a scope read back from storage:
// nil/empty stays empty (unscoped), duplicates collapse, and the result is
// sorted so consumers see a deterministic set.
func normalizeStoredPipelineIDs(ids []uint) []uint {
	seen := map[uint]bool{}
	out := make([]uint, 0, len(ids))
	for _, id := range ids {
		if id != 0 && !seen[id] {
			seen[id] = true
			out = append(out, id)
		}
	}
	sort.Slice(out, func(i, j int) bool { return out[i] < out[j] })
	return out
}

// toProtoRoleBinding renders a role binding as its Database-service form.
func toProtoRoleBinding(b *models.RoleBinding) *dbpb.RoleBinding {
	out := &dbpb.RoleBinding{
		Id:            int64(b.ID),
		PrincipalKind: b.PrincipalKind,
		PrincipalId:   b.PrincipalID,
		RoleName:      b.RoleName,
		Origin:        b.Origin,
		CreatedAt:     timestamppb.New(b.CreatedAt),
	}
	return out
}

// nonNilStrings returns a non-nil slice so that an empty set is stored as an
// empty JSON array rather than null.
func nonNilStrings(s []string) []string {
	if s == nil {
		return []string{}
	}
	return s
}

// toProtoApprovalGroup renders an approval group (F-27) as its
// Database-service form.
func toProtoApprovalGroup(group *models.ApprovalGroup) *dbpb.ApprovalGroup {
	return &dbpb.ApprovalGroup{
		Id:          int64(group.ID),
		Name:        group.Name,
		Description: group.Description,
		Members:     nonNilStrings(group.Members),
		ClaimName:   group.ClaimName,
		ClaimValue:  group.ClaimValue,
		CreatedAt:   timestamppb.New(group.CreatedAt),
		UpdatedAt:   timestamppb.New(group.UpdatedAt),
	}
}

// toProtoApprovalVote renders a quorum-ledger vote (F-27) as its
// Database-service form.
func toProtoApprovalVote(vote *models.ApprovalVote) *dbpb.ApprovalVote {
	return &dbpb.ApprovalVote{
		JobId:    int64(vote.JobID),
		Step:     vote.Step,
		Attempt:  vote.Attempt,
		Actor:    vote.Actor,
		Decision: vote.Decision,
		At:       timestamppb.New(vote.At),
	}
}
