package database

import (
	"context"
	"log/slog"
	"os"
	"testing"
	"time"

	dbpb "cdrom/internal/gen/cdrom/db/v1"
	"cdrom/internal/models"
)

// TestOverviewClassifiesCells seeds pipelines, runs, and jobs directly and
// asserts the board: column order (general first, then alphabetical),
// per-column classification from the newest decisive run, row ordering by
// pipeline name, and the slim pipeline projection.
func TestOverviewClassifiesCells(t *testing.T) {
	logger := slog.New(slog.NewJSONHandler(os.Stderr, nil))
	db, err := Open(Config{Backend: BackendSQLite, SQLitePath: t.TempDir() + "/overview.db"}, logger)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer Close(db)
	if err := Migrate(db, logger); err != nil {
		t.Fatalf("Migrate: %v", err)
	}
	srv := NewServer(db)
	ctx := context.Background()

	// Real environments: prod + staging (staging gets no jobs → all idle).
	if err := db.Create(&[]models.Environment{
		{Name: "prod"},
		{Name: "staging"},
	}).Error; err != nil {
		t.Fatalf("seed environments: %v", err)
	}

	uid := func(id uint) *uint { return &id }
	started := func(minute int) *time.Time {
		ts := time.Date(2026, 1, 1, 12, minute, 0, 0, time.UTC)
		return &ts
	}

	// Pipelines deliberately seeded out of name order.
	zeta := models.Pipeline{Name: "zeta", Description: "last alphabetically", Disabled: true}
	alpha := models.Pipeline{Name: "alpha", Description: "deploying to prod"}
	mid := models.Pipeline{Name: "mid", Description: "gated in prod"}
	bad := models.Pipeline{Name: "bad", Description: "failed in prod"}
	good := models.Pipeline{Name: "good", Description: "deployed to prod"}
	quiet := models.Pipeline{Name: "quiet", Description: "nothing decisive"}
	if err := db.Create(&[]models.Pipeline{zeta, alpha, mid, bad, good, quiet}).Error; err != nil {
		t.Fatalf("seed pipelines: %v", err)
	}
	// Reload ids (Create fills them on the passed values only for single rows;
	// re-fetch by name to be safe).
	var seeded []models.Pipeline
	if err := db.Order("id").Find(&seeded).Error; err != nil {
		t.Fatalf("reload pipelines: %v", err)
	}
	byName := map[string]uint{}
	for _, p := range seeded {
		byName[p.Name] = p.ID
	}

	// Runs: older succeeded runs plus newer decisive runs per pipeline.
	newRun := func(pipelineID uint, status models.RunStatus, minute int, release string) uint {
		run := models.PipelineRun{
			PipelineID:  pipelineID,
			Status:      status,
			ReleaseName: release,
			StartedAt:   started(minute),
		}
		if err := db.Create(&run).Error; err != nil {
			t.Fatalf("seed run: %v", err)
		}
		return run.ID
	}
	addJob := func(pipelineID, runID uint, status models.JobStatus, environment string) {
		job := models.Job{
			PipelineID:  uid(pipelineID),
			RunID:       uid(runID),
			Status:      status,
			Environment: environment,
		}
		if err := db.Create(&job).Error; err != nil {
			t.Fatalf("seed job: %v", err)
		}
	}
	addJobTimed := func(pipelineID, runID uint, status models.JobStatus, environment string, startedMinute, finishedMinute int) {
		job := models.Job{
			PipelineID:  uid(pipelineID),
			RunID:       uid(runID),
			Status:      status,
			Environment: environment,
			StartedAt:   started(startedMinute),
		}
		if finishedMinute >= 0 {
			job.FinishedAt = started(finishedMinute)
		}
		if err := db.Create(&job).Error; err != nil {
			t.Fatalf("seed timed job: %v", err)
		}
	}

	// alpha: prod older succeeded, newer running → running (newest wins).
	oldAlpha := newRun(byName["alpha"], models.RunStatusSucceeded, 1, "alpha-old")
	newAlpha := newRun(byName["alpha"], models.RunStatusRunning, 2, "alpha-new")
	addJob(byName["alpha"], oldAlpha, models.JobStatusSucceeded, "prod")
	addJob(byName["alpha"], newAlpha, models.JobStatusRunning, "prod")
	// alpha also has a general (environment-less) succeeded job → general deployed.
	addJob(byName["alpha"], oldAlpha, models.JobStatusSucceeded, "")

	// mid: prod older succeeded, newer gated → gated. Jobs carry their own
	// times: the deployed candidate's job finished at minute 3 while the
	// gated job only started (minute 2, unfinished) — the run itself has
	// no finished_at, so the tile must use the JOB's times.
	oldMid := newRun(byName["mid"], models.RunStatusSucceeded, 1, "mid-old")
	newMid := newRun(byName["mid"], models.RunStatusWaitingGate, 2, "mid-gated")
	addJobTimed(byName["mid"], oldMid, models.JobStatusSucceeded, "prod", 1, 3)
	addJobTimed(byName["mid"], newMid, models.JobStatusAwaitingApproval, "prod", 2, -1)

	// bad: prod older succeeded, newer failed → failed.
	oldBad := newRun(byName["bad"], models.RunStatusSucceeded, 1, "bad-old")
	newBad := newRun(byName["bad"], models.RunStatusFailed, 2, "bad-new")
	addJob(byName["bad"], oldBad, models.JobStatusSucceeded, "prod")
	addJob(byName["bad"], newBad, models.JobStatusFailed, "prod")

	// good: only a succeeded prod job → deployed.
	goodRun := newRun(byName["good"], models.RunStatusSucceeded, 1, "good-1")
	addJob(byName["good"], goodRun, models.JobStatusSucceeded, "prod")

	// quiet: only a pending prod job → idle (walked past, no decisive run).
	quietRun := newRun(byName["quiet"], models.RunStatusPending, 1, "")
	addJob(byName["quiet"], quietRun, models.JobStatusPending, "prod")

	resp, err := srv.Overview(ctx, &dbpb.OverviewRequest{})
	if err != nil {
		t.Fatalf("Overview: %v", err)
	}

	wantColumns := []string{"general", "prod", "staging"}
	if got := resp.GetEnvironments(); len(got) != len(wantColumns) {
		t.Fatalf("environments = %v, want %v", got, wantColumns)
	}
	for i, want := range wantColumns {
		if got := resp.GetEnvironments()[i]; got != want {
			t.Errorf("environments[%d] = %q, want %q", i, got, want)
		}
	}

	rows := resp.GetRows()
	if len(rows) != 6 {
		t.Fatalf("rows = %d, want 6", len(rows))
	}
	wantOrder := []string{"alpha", "bad", "good", "mid", "quiet", "zeta"}
	for i, want := range wantOrder {
		if got := rows[i].GetPipeline().GetName(); got != want {
			t.Errorf("rows[%d] = %q, want %q (sorted by name)", i, got, want)
		}
	}

	findRow := func(name string) *dbpb.OverviewRow {
		for _, row := range rows {
			if row.GetPipeline().GetName() == name {
				return row
			}
		}
		t.Fatalf("no row for %q", name)
		return nil
	}
	cell := func(row *dbpb.OverviewRow, column string) *dbpb.OverviewCell {
		for _, c := range row.GetCells() {
			if c.GetEnvironment() == column {
				return c
			}
		}
		t.Fatalf("%s: no cell for %q", row.GetPipeline().GetName(), column)
		return nil
	}

	alphaRow := findRow("alpha")
	if got := cell(alphaRow, "prod").GetState(); got != "running" {
		t.Errorf("alpha/prod = %q, want running", got)
	}
	if got := cell(alphaRow, "prod").GetRun().GetId(); got != int64(newAlpha) {
		t.Errorf("alpha/prod run = %d, want newest run %d", got, newAlpha)
	}
	if got := cell(alphaRow, "prod").GetRun().GetReleaseName(); got != "alpha-new" {
		t.Errorf("alpha/prod release = %q, want alpha-new", got)
	}
	if got := cell(alphaRow, "general").GetState(); got != "deployed" {
		t.Errorf("alpha/general = %q, want deployed", got)
	}
	if got := cell(alphaRow, "staging").GetState(); got != "idle" {
		t.Errorf("alpha/staging = %q, want idle", got)
	}

	if got := cell(findRow("mid"), "prod").GetState(); got != "gated" {
		t.Errorf("mid/prod = %q, want gated", got)
	}
	// Candidates carry the full decisive history newest-first: the gated
	// headline, then the older deployed release underneath it.
	midCandidates := cell(findRow("mid"), "prod").GetCandidates()
	if len(midCandidates) != 2 || midCandidates[0].GetState() != "gated" || midCandidates[1].GetState() != "deployed" {
		t.Errorf("mid/prod candidates = %v, want [gated, deployed]", midCandidates)
	}
	if len(midCandidates) == 2 && midCandidates[1].GetRun().GetId() != int64(oldMid) {
		t.Errorf("mid/prod second candidate run = %d, want older run %d", midCandidates[1].GetRun().GetId(), oldMid)
	}
	// Candidate job times come from the representative JOB, not the run:
	// the deployed candidate finished at minute 3; the gated candidate
	// only started at minute 2 and has no finish yet.
	if len(midCandidates) == 2 {
		if got := midCandidates[1].GetJobFinishedAt().AsTime(); !got.Equal(*started(3)) {
			t.Errorf("mid/prod deployed candidate job_finished_at = %v, want %v", got, *started(3))
		}
		if got := midCandidates[0].GetJobStartedAt().AsTime(); !got.Equal(*started(2)) {
			t.Errorf("mid/prod gated candidate job_started_at = %v, want %v", got, *started(2))
		}
		if got := midCandidates[0].GetJobFinishedAt(); got != nil {
			t.Errorf("mid/prod gated candidate job_finished_at = %v, want nil", got)
		}
	}
	if got := cell(findRow("bad"), "prod").GetState(); got != "failed" {
		t.Errorf("bad/prod = %q, want failed", got)
	}
	if got := cell(findRow("good"), "prod").GetState(); got != "deployed" {
		t.Errorf("good/prod = %q, want deployed", got)
	}
	if got := cell(findRow("quiet"), "prod").GetState(); got != "idle" {
		t.Errorf("quiet/prod = %q, want idle", got)
	}
	if got := cell(findRow("quiet"), "prod").GetRun(); got != nil {
		t.Errorf("quiet/prod run = %v, want nil for idle", got)
	}

	// zeta: no jobs at all → every cell idle; slim projection keeps the
	// disabled flag and drops job definitions.
	zetaRow := findRow("zeta")
	for _, c := range zetaRow.GetCells() {
		if got := c.GetState(); got != "idle" {
			t.Errorf("zeta/%s = %q, want idle", c.GetEnvironment(), got)
		}
	}
	if !zetaRow.GetPipeline().GetDisabled() {
		t.Errorf("zeta disabled = false, want true")
	}
	if len(zetaRow.GetPipeline().GetJobs()) != 0 {
		t.Errorf("zeta jobs = %d, want slim projection with none", len(zetaRow.GetPipeline().GetJobs()))
	}

	// Restricted (F-14): only the listed pipelines board; columns still
	// render, and an empty list boards no rows at all.
	restricted, err := srv.Overview(ctx, &dbpb.OverviewRequest{PipelineIds: []int64{int64(byName["good"])}, Restricted: true})
	if err != nil {
		t.Fatalf("Overview (restricted): %v", err)
	}
	if len(restricted.GetRows()) != 1 || restricted.GetRows()[0].GetPipeline().GetName() != "good" {
		t.Errorf("restricted rows = %v, want only good", restricted.GetRows())
	}
	if len(restricted.GetEnvironments()) != len(wantColumns) {
		t.Errorf("restricted environments = %v, want %v", restricted.GetEnvironments(), wantColumns)
	}
	empty, err := srv.Overview(ctx, &dbpb.OverviewRequest{PipelineIds: []int64{}, Restricted: true})
	if err != nil {
		t.Fatalf("Overview (restricted empty): %v", err)
	}
	if len(empty.GetRows()) != 0 {
		t.Errorf("restricted-empty rows = %d, want 0", len(empty.GetRows()))
	}
}
