package database

import (
	"context"
	"sort"
	"time"

	dbpb "cdrom/internal/gen/cdrom/db/v1"
	"cdrom/internal/models"

	"google.golang.org/protobuf/types/known/timestamppb"
)

// Overview builds the deployment board in one shot: every environment
// column plus, per pipeline, one cell per column classifying the newest run
// that touched that environment. Four bulk reads (pipelines, environments,
// jobs, runs) feed a pure in-memory classification, replacing the UI's former
// fan-out of one runs request per pipeline.
//
// Classification mirrors the board's long-standing rule: walk a column's
// runs newest-first (by started_at) and take the first DECISIVE one —
// running → running, gated (awaiting_approval / awaiting_proceed /
// parked) → gated, failed / timed_out → failed, succeeded → deployed.
// Pending, cancelled, and skipped runs are walked past (an older deployed
// release still stands); no decisive run → idle. Columns are the real
// environments in display-position order (the Environments page's drag
// order) plus a synthetic "general" column, first, when any job targets no
// environment.
func (s *Server) Overview(ctx context.Context, req *dbpb.OverviewRequest) (*dbpb.OverviewResponse, error) {
	db := s.db.WithContext(ctx)

	// A restricted request (F-14) boards only the caller's visible
	// pipelines; an empty list means no rows at all (the columns still
	// render, so the board degrades to an empty grid, not a bare error).
	pipelineQuery := db.Model(&models.Pipeline{})
	if req.GetRestricted() {
		if len(req.PipelineIds) == 0 {
			pipelineQuery = pipelineQuery.Where("1 = 0")
		} else {
			pipelineQuery = pipelineQuery.Where("id IN ?", req.PipelineIds)
		}
	}
	var pipelines []models.Pipeline
	if err := pipelineQuery.Order("id").Find(&pipelines).Error; err != nil {
		return nil, grpcErr(err)
	}
	var environments []models.Environment
	if err := db.Order("position ASC, name ASC").Find(&environments).Error; err != nil {
		return nil, grpcErr(err)
	}
	var jobs []models.Job
	if err := db.Order("id").Find(&jobs).Error; err != nil {
		return nil, grpcErr(err)
	}
	var runs []models.PipelineRun
	if err := db.Order("id DESC").Find(&runs).Error; err != nil {
		return nil, grpcErr(err)
	}

	columns := overviewColumns(environments, jobs)
	runsByID := make(map[uint]*models.PipelineRun, len(runs))
	for i := range runs {
		runsByID[runs[i].ID] = &runs[i]
	}
	jobsByPipeline := make(map[uint][]models.Job)
	for _, job := range jobs {
		if job.PipelineID != nil {
			jobsByPipeline[*job.PipelineID] = append(jobsByPipeline[*job.PipelineID], job)
		}
	}

	response := &dbpb.OverviewResponse{Environments: columns}
	for i := range pipelines {
		pipeline := &pipelines[i]
		cells := make([]*dbpb.OverviewCell, 0, len(columns))
		for _, column := range columns {
			cell := overviewClassify(column, jobsByPipeline[pipeline.ID], runsByID)
			cells = append(cells, cell)
		}
		row := &dbpb.OverviewRow{Pipeline: s.slimOverviewPipeline(ctx, pipeline), Cells: cells}
		response.Rows = append(response.Rows, row)
	}
	sort.SliceStable(response.Rows, func(i, j int) bool {
		return response.Rows[i].Pipeline.GetName() < response.Rows[j].Pipeline.GetName()
	})
	return response, nil
}

// overviewColumns derives the board's columns: "general" first when any job
// targets no environment, then the real environments in display-position
// order (ties by name). Environments named only by jobs (no row) trail,
// alphabetically.
func overviewColumns(environments []models.Environment, jobs []models.Job) []string {
	known := make(map[string]bool, len(environments))
	for _, env := range environments {
		known[env.Name] = true
	}
	hasGeneral := false
	unlisted := make(map[string]bool)
	for _, job := range jobs {
		if job.Environment == "" {
			hasGeneral = true
		} else if !known[job.Environment] {
			unlisted[job.Environment] = true
		}
	}
	ordered := make([]string, 0, len(environments)+len(unlisted)+1)
	if hasGeneral {
		ordered = append(ordered, "general")
	}
	// `environments` arrives ordered by position (ties by name) from the
	// query, so appending in slice order IS the display order.
	for _, env := range environments {
		ordered = append(ordered, env.Name)
	}
	rest := make([]string, 0, len(unlisted))
	for name := range unlisted {
		rest = append(rest, name)
	}
	sort.Strings(rest)
	return append(ordered, rest...)
}

// overviewClassify classifies one pipeline's jobs in one column into a cell
// state, walking the column's runs newest-first and collecting EVERY decisive
// run (newest first). The first decisive run is the headline (state/run);
// the rest ride along as candidates, so the UI can surface a lower-priority
// state (e.g. the last deployed release under a gate) without re-fetching.
func overviewClassify(column string, pipelineJobs []models.Job, runsByID map[uint]*models.PipelineRun) *dbpb.OverviewCell {
	type runBucket struct {
		run      *models.PipelineRun
		statuses []models.JobStatus
		jobs     []models.Job
	}
	buckets := make(map[uint]*runBucket)
	for _, job := range pipelineJobs {
		columnMatch := (column == "general" && job.Environment == "") ||
			(column != "general" && job.Environment == column)
		if !columnMatch || job.RunID == nil {
			continue
		}
		run, ok := runsByID[*job.RunID]
		if !ok {
			continue
		}
		bucket := buckets[*job.RunID]
		if bucket == nil {
			bucket = &runBucket{run: run}
			buckets[*job.RunID] = bucket
		}
		bucket.statuses = append(bucket.statuses, job.Status)
		bucket.jobs = append(bucket.jobs, job)
	}
	ordered := make([]*runBucket, 0, len(buckets))
	for _, bucket := range buckets {
		ordered = append(ordered, bucket)
	}
	sort.SliceStable(ordered, func(i, j int) bool {
		return overviewRunStartedAt(ordered[i].run).After(overviewRunStartedAt(ordered[j].run))
	})
	candidates := make([]*dbpb.OverviewCandidate, 0, len(ordered))
	for _, bucket := range ordered {
		state := ""
		switch {
		case overviewAnyStatus(bucket.statuses, models.JobStatusRunning):
			state = "running"
		case overviewAnyStatus(bucket.statuses, models.JobStatusAwaitingApproval, models.JobStatusAwaitingProceed, models.JobStatusParked):
			state = "gated"
		case overviewAnyStatus(bucket.statuses, models.JobStatusFailed, models.JobStatusTimedOut):
			state = "failed"
		case overviewAnyStatus(bucket.statuses, models.JobStatusSucceeded):
			state = "deployed"
		}
		if state != "" {
			candidate := &dbpb.OverviewCandidate{State: state, Run: toProtoRun(bucket.run)}
			if rep := overviewRepresentativeJob(bucket.jobs, overviewStateJobs[state]...); rep != nil {
				if rep.StartedAt != nil {
					candidate.JobStartedAt = timestamppb.New(*rep.StartedAt)
				}
				if rep.FinishedAt != nil {
					candidate.JobFinishedAt = timestamppb.New(*rep.FinishedAt)
				}
			}
			candidates = append(candidates, candidate)
		}
		// pending / cancelled / skipped: keep looking at older runs.
	}
	if len(candidates) == 0 {
		return &dbpb.OverviewCell{Environment: column, State: "idle"}
	}
	headline := candidates[0]
	return &dbpb.OverviewCell{
		Environment: column,
		State:       headline.State,
		Run:         headline.Run,
		Candidates:  candidates,
	}
}

// overviewRunStartedAt returns a run's start time for ordering (zero when
// unset, so a never-started run sorts oldest).
func overviewRunStartedAt(run *models.PipelineRun) time.Time {
	if run.StartedAt != nil {
		return *run.StartedAt
	}
	return time.Time{}
}

// overviewAnyStatus reports whether any status in the list equals one of the
// wanted statuses.
func overviewAnyStatus(statuses []models.JobStatus, wanted ...models.JobStatus) bool {
	for _, status := range statuses {
		for _, want := range wanted {
			if status == want {
				return true
			}
		}
	}
	return false
}

// overviewStateJobs maps a cell state to the job statuses that produce it —
// the families overviewClassify tests with overviewAnyStatus.
var overviewStateJobs = map[string][]models.JobStatus{
	"running":  {models.JobStatusRunning},
	"gated":    {models.JobStatusAwaitingApproval, models.JobStatusAwaitingProceed, models.JobStatusParked},
	"failed":   {models.JobStatusFailed, models.JobStatusTimedOut},
	"deployed": {models.JobStatusSucceeded},
}

// overviewRepresentativeJob picks the job whose times represent a state for
// a run in a column: among jobs in the state's family, the one with the
// LATEST activity (finished_at, else started_at, else zero). Fan-out jobs
// can put several jobs in one family; the latest-finishing one is the
// closest thing to "when this landed". Nil when no job matches.
func overviewRepresentativeJob(jobs []models.Job, wanted ...models.JobStatus) *models.Job {
	var best *models.Job
	bestActivity := time.Time{}
	for i := range jobs {
		job := &jobs[i]
		matched := false
		for _, want := range wanted {
			if job.Status == want {
				matched = true
				break
			}
		}
		if !matched {
			continue
		}
		activity := time.Time{}
		if job.FinishedAt != nil {
			activity = *job.FinishedAt
		} else if job.StartedAt != nil {
			activity = *job.StartedAt
		}
		if best == nil || activity.After(bestActivity) {
			best, bestActivity = job, activity
		}
	}
	return best
}

// slimOverviewPipeline projects a pipeline onto the board's slim shape: id,
// name, description, labels, and disabled only — no job definitions,
// triggers, params, secrets, or sources. Labels are hydrated from the Label
// table (the same source ListPipelines uses).
func (s *Server) slimOverviewPipeline(ctx context.Context, pipeline *models.Pipeline) *dbpb.Pipeline {
	s.hydratePipelineLabels(ctx, pipeline)
	return &dbpb.Pipeline{
		Id:          int64(pipeline.ID),
		Name:        pipeline.Name,
		Description: pipeline.Description,
		Labels:      pipeline.Labels,
		Disabled:    pipeline.Disabled,
	}
}
