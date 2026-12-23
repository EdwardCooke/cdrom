package api

import (
	"context"
	"io"
	"log/slog"
	"net"
	"sync"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/grpc/test/bufconn"
	"google.golang.org/protobuf/types/known/timestamppb"

	apipb "cdrom/internal/gen/cdrom/api/v1"
	artifactspb "cdrom/internal/gen/cdrom/artifacts/v1"
	dbpb "cdrom/internal/gen/cdrom/db/v1"
	"cdrom/internal/services/artifacts"
	databaseservice "cdrom/internal/services/database"
)

// startArtifactsServer boots a real Artifacts gRPC server on an in-process
// bufconn listener rooted at a temp dir, and returns a connected client.
func startArtifactsServer(t *testing.T) artifactspb.ArtifactsClient {
	t.Helper()
	srvImpl, err := artifacts.NewFilesystemServer(t.TempDir())
	if err != nil {
		t.Fatalf("NewFilesystemServer: %v", err)
	}
	lis := bufconn.Listen(1 << 20)
	srv := grpc.NewServer()
	artifactspb.RegisterArtifactsServer(srv, srvImpl)
	go func() { _ = srv.Serve(lis) }()
	t.Cleanup(srv.Stop)

	conn, err := grpc.DialContext(context.Background(), "bufconn",
		grpc.WithContextDialer(func(context.Context, string) (net.Conn, error) { return lis.Dial() }),
		grpc.WithInsecure(),
	)
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	return artifactspb.NewArtifactsClient(conn)
}

// startDBServer boots a real Database gRPC service (SQLite in a temp dir)
// on an in-process bufconn listener and returns a connected client. Since
// the F-21.6 storage redesign the API's artifact/log mediation is record-
// based, so tests exercising those paths need a REAL database service.
func startDBServer(t *testing.T) dbpb.DatabaseClient {
	t.Helper()
	dir := t.TempDir()
	dbh, err := databaseservice.Open(databaseservice.Config{
		Backend:    databaseservice.BackendSQLite,
		SQLitePath: dir + "/grcp_test.db",
	}, slog.Default())
	if err != nil {
		t.Fatalf("database.Open: %v", err)
	}
	t.Cleanup(func() { _ = databaseservice.Close(dbh) })
	if err := databaseservice.Migrate(dbh, slog.Default()); err != nil {
		t.Fatalf("database.Migrate: %v", err)
	}
	dbSvc := databaseservice.NewServer(dbh)
	lis := bufconn.Listen(1 << 20)
	srv := grpc.NewServer()
	dbpb.RegisterDatabaseServer(srv, dbSvc)
	go func() { _ = srv.Serve(lis) }()
	t.Cleanup(srv.Stop)

	conn, err := grpc.DialContext(context.Background(), "bufconn",
		grpc.WithContextDialer(func(context.Context, string) (net.Conn, error) { return lis.Dial() }),
		grpc.WithInsecure(),
	)
	if err != nil {
		t.Fatalf("dial db: %v", err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	return dbpb.NewDatabaseClient(conn)
}

// startAPIServer boots a real API gRPC server on an in-process bufconn
// listener and returns a connected client. The optional trailing db client
// supplies the record ledger (required for the translated artifact/log
// paths; omitted for tests that exercise only the agent-control surface).
func startAPIServer(t *testing.T, artifacts artifactspb.ArtifactsClient, hub *EventHub, db ...dbpb.DatabaseClient) apipb.APIClient {
	t.Helper()
	var dbc dbpb.DatabaseClient
	if len(db) > 0 {
		dbc = db[0]
	}
	lis := bufconn.Listen(1 << 20)
	srv := grpc.NewServer()
	apipb.RegisterAPIServer(srv, NewGRPCServer(dbc, artifacts, hub, nil, nil, nil))
	go func() { _ = srv.Serve(lis) }()
	t.Cleanup(srv.Stop)

	conn, err := grpc.DialContext(context.Background(), "bufconn",
		grpc.WithContextDialer(func(context.Context, string) (net.Conn, error) { return lis.Dial() }),
		grpc.WithInsecure(),
	)
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	return apipb.NewAPIClient(conn)
}

// readLog streams a job's log THROUGH THE API (the record-mediated path:
// the API translates (job, name) to the log's blob uid and streams the
// blob) and returns its text, failing the test on error.
func readLog(t *testing.T, client apipb.APIClient, jobID, name string) string {
	t.Helper()
	stream, err := client.DownloadArtifact(context.Background(), &apipb.LogFileRef{Namespace: jobID, Name: name})
	if err != nil {
		t.Fatalf("DownloadArtifact %s: %v", name, err)
	}
	var out []byte
	for {
		chunk, err := stream.Recv()
		if err == io.EOF {
			break
		}
		if err != nil {
			t.Fatalf("recv %s: %v", name, err)
		}
		out = append(out, chunk.GetData()...)
	}
	return string(out)
}

// TestStreamJobLogsPersistsAndPublishes streams a job's output to the API and
// verifies the API (a) persists it to the artifacts service — one file per
// step plus the combined job.log — and (b) fans it out to the UI over the
// event hub as a job_log event.
func TestStreamJobLogsPersistsAndPublishes(t *testing.T) {
	artifacts := startArtifactsServer(t)
	db := startDBServer(t)
	hub := NewEventHub()
	events, cancel := hub.Subscribe()
	defer cancel()

	client := startAPIServer(t, artifacts, hub, db)
	ctx := context.Background()

	// A FIXED emission time so the persisted stamps are deterministic.
	emit := time.Date(2026, 12, 23, 10, 0, 0, 0, time.UTC)
	stamp := emit.UTC().Format(logTimestampLayout) + " │ "

	stream, err := client.StreamJobLogs(ctx)
	if err != nil {
		t.Fatalf("StreamJobLogs: %v", err)
	}
	// Step 0 stdout: the first chunk carries metadata.
	if err := stream.Send(&apipb.JobLogChunk{
		Metadata:  &apipb.JobLogMetadata{JobId: 42, StepName: "step0", Stream: apipb.JobLogStream_JOB_LOG_STREAM_STDOUT},
		Data:      []byte("hello "),
		EmittedAt: timestamppb.New(emit),
	}); err != nil {
		t.Fatalf("send: %v", err)
	}
	// Step 0 stdout continued (the sink carries metadata on every chunk).
	if err := stream.Send(&apipb.JobLogChunk{
		Metadata:  &apipb.JobLogMetadata{JobId: 42, StepName: "step0", Stream: apipb.JobLogStream_JOB_LOG_STREAM_STDOUT},
		Data:      []byte("world"),
		EmittedAt: timestamppb.New(emit),
	}); err != nil {
		t.Fatalf("send: %v", err)
	}
	// Step 1 stderr.
	if err := stream.Send(&apipb.JobLogChunk{
		Metadata:  &apipb.JobLogMetadata{JobId: 42, StepName: "step1", Stream: apipb.JobLogStream_JOB_LOG_STREAM_STDERR},
		Data:      []byte("boom"),
		EmittedAt: timestamppb.New(emit),
	}); err != nil {
		t.Fatalf("send: %v", err)
	}
	resp, err := stream.CloseAndRecv()
	if err != nil {
		t.Fatalf("close: %v", err)
	}
	if want := int64(len("hello ") + len("world") + len("boom")); resp.GetReceived() != want {
		t.Errorf("received = %d, want %d", resp.GetReceived(), want)
	}

	// The API persisted one file per step plus the combined job.log, each
	// line carrying its RFC3339-millis emission stamp. "hello " + "world" is
	// ONE unterminated line (stamped once, at its start); "boom" is its own.
	if got := readLog(t, client, "42", "step0.log"); got != stamp+"hello world" {
		t.Errorf("step0.log = %q, want %q", got, stamp+"hello world")
	}
	if got := readLog(t, client, "42", "step1.log"); got != stamp+"boom" {
		t.Errorf("step1.log = %q, want %q", got, stamp+"boom")
	}
	if got := readLog(t, client, "42", jobLogName); got != stamp+"hello world"+stamp+"boom" {
		t.Errorf("job.log = %q, want %q", got, stamp+"hello world"+stamp+"boom")
	}

	// The API published a job_log event per chunk.
	var sawStep0, sawStep1 bool
	for i := 0; i < 3; i++ {
		ev := <-events
		if ev.Type != EventJobLog || ev.JobID != 42 {
			t.Fatalf("event = %+v, want a job_log event for job 42", ev)
		}
		if ev.StepName == "step0" && ev.Stream == JobLogStreamStdout {
			sawStep0 = true
		}
		if ev.StepName == "step1" && ev.Stream == JobLogStreamStderr {
			sawStep1 = true
		}
	}
	if !sawStep0 {
		t.Error("did not see a step0 stdout job_log event")
	}
	if !sawStep1 {
		t.Error("did not see a step1 stderr job_log event")
	}
}

// TestStreamJobLogsRequiresMetadata verifies the first chunk must carry
// metadata with a job_id.
func TestStreamJobLogsRequiresMetadata(t *testing.T) {
	client := startAPIServer(t, startArtifactsServer(t), nil)
	stream, err := client.StreamJobLogs(context.Background())
	if err != nil {
		t.Fatalf("StreamJobLogs: %v", err)
	}
	if err := stream.Send(&apipb.JobLogChunk{Data: []byte("x")}); err != nil {
		t.Fatalf("send: %v", err)
	}
	if _, err := stream.CloseAndRecv(); err == nil {
		t.Error("expected an error for a first chunk without metadata")
	}
}

// TestNotifyJobStatusPublishes verifies that the scheduler's watchdog can fan
// a job-status change (e.g. a job reaped as timed_out) out to the UI over the
// event hub (F-03), mirroring the job_status events a target's report would
// produce. It does not touch the database.
func TestNotifyJobStatusPublishes(t *testing.T) {
	hub := NewEventHub()
	events, cancel := hub.Subscribe()
	defer cancel()

	client := startAPIServer(t, startArtifactsServer(t), hub)
	ctx := context.Background()

	if _, err := client.NotifyJobStatus(ctx, &apipb.NotifyJobStatusRequest{
		JobId:  42,
		Status: dbpb.JobStatus_JOB_STATUS_TIMED_OUT,
	}); err != nil {
		t.Fatalf("NotifyJobStatus: %v", err)
	}

	select {
	case ev := <-events:
		if ev.Type != EventJobStatus || ev.JobID != 42 || ev.Status != "timed_out" {
			t.Errorf("event = %+v, want a job_status event for job 42 (timed_out)", ev)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("no job_status event published for NotifyJobStatus")
	}
}

// TestNotifyJobStatusValidation verifies that a NotifyJobStatus call with a
// missing job id or status is rejected.
func TestNotifyJobStatusValidation(t *testing.T) {
	client := startAPIServer(t, startArtifactsServer(t), nil)
	ctx := context.Background()

	if _, err := client.NotifyJobStatus(ctx, &apipb.NotifyJobStatusRequest{Status: dbpb.JobStatus_JOB_STATUS_TIMED_OUT}); err == nil {
		t.Error("expected an error for a missing job id")
	}
	if _, err := client.NotifyJobStatus(ctx, &apipb.NotifyJobStatusRequest{JobId: 42}); err == nil {
		t.Error("expected an error for a missing status")
	}
}

// TestNotifyRunStatusPublishes verifies that the scheduler's run-status loop
// can fan a pipeline-run status change out to the UI over the event hub
// (F-07), mirroring the run_status events the API publishes when a run is
// created. It does not touch the database.
func TestNotifyRunStatusPublishes(t *testing.T) {
	hub := NewEventHub()
	events, cancel := hub.Subscribe()
	defer cancel()

	client := startAPIServer(t, startArtifactsServer(t), hub)
	ctx := context.Background()

	if _, err := client.NotifyRunStatus(ctx, &apipb.NotifyRunStatusRequest{
		RunId:  42,
		Status: dbpb.RunStatus_RUN_STATUS_SUCCEEDED,
	}); err != nil {
		t.Fatalf("NotifyRunStatus: %v", err)
	}

	select {
	case ev := <-events:
		if ev.Type != EventRunStatus || ev.RunID != 42 || ev.Status != "succeeded" {
			t.Errorf("event = %+v, want a run_status event for run 42 (succeeded)", ev)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("no run_status event published for NotifyRunStatus")
	}
}

// TestNotifyRunStatusValidation verifies that a NotifyRunStatus call with a
// missing run id or status is rejected.
func TestNotifyRunStatusValidation(t *testing.T) {
	client := startAPIServer(t, startArtifactsServer(t), nil)
	ctx := context.Background()

	if _, err := client.NotifyRunStatus(ctx, &apipb.NotifyRunStatusRequest{Status: dbpb.RunStatus_RUN_STATUS_SUCCEEDED}); err == nil {
		t.Error("expected an error for a missing run id")
	}
	if _, err := client.NotifyRunStatus(ctx, &apipb.NotifyRunStatusRequest{RunId: 42}); err == nil {
		t.Error("expected an error for a missing status")
	}
}

// TestCancelJobDeliversToAgent verifies that the API's CancelJob RPC (F-05)
// delivers a JobCancellation down a watching agent's WatchJobs stream, so the
// agent can interrupt the running job.
func TestCancelJobDeliversToAgent(t *testing.T) {
	client := startAPIServer(t, startArtifactsServer(t), nil)
	ctx := context.Background()

	// An agent opens a WatchJobs stream.
	stream, err := client.WatchJobs(ctx, &apipb.WatchJobsRequest{AgentName: "w1", Group: "pool-a"})
	if err != nil {
		t.Fatalf("WatchJobs: %v", err)
	}

	// The server registers the agent's stream asynchronously as the
	// WatchJobs RPC is established, so the first CancelJob may land before the
	// agent is registered (and be dropped). Retry the cancel until the
	// cancellation is delivered to the agent's stream.
	type recvResult struct {
		message *apipb.WatchMessage
		err     error
	}
	resultCh := make(chan recvResult, 1)
	go func() {
		message, err := stream.Recv()
		resultCh <- recvResult{message: message, err: err}
	}()

	deadline := time.Now().Add(2 * time.Second)
	for {
		if _, err := client.CancelJob(ctx, &apipb.CancelJobRequest{JobId: 42}); err != nil {
			t.Fatalf("CancelJob: %v", err)
		}
		select {
		case result := <-resultCh:
			if result.err != nil {
				t.Fatalf("recv: %v", result.err)
			}
			cancellation := result.message.GetCancellation()
			if cancellation == nil {
				t.Fatalf("message = %+v, want a cancellation", result.message)
			}
			if cancellation.GetJobId() != 42 {
				t.Errorf("cancellation job = %d, want 42", cancellation.GetJobId())
			}
			return
		case <-time.After(50 * time.Millisecond):
			// No cancellation yet (the agent may not be registered); retry.
		}
		if time.Now().After(deadline) {
			t.Fatal("no cancellation delivered to the agent's stream")
		}
	}
}

// TestCancelJobValidation verifies that a CancelJob call with a missing job id
// is rejected.
func TestCancelJobValidation(t *testing.T) {
	client := startAPIServer(t, startArtifactsServer(t), nil)
	if _, err := client.CancelJob(context.Background(), &apipb.CancelJobRequest{}); err == nil {
		t.Error("expected an error for a missing job id")
	}
}

// fakeArtifacts wraps a real artifacts client and can make AppendBlob fail
// (to simulate an artifacts-service outage). All other methods delegate to
// the embedded real client.
type fakeArtifacts struct {
	artifactspb.ArtifactsClient
	mu         sync.Mutex
	failAppend bool
}

func (f *fakeArtifacts) setFailAppend(fail bool) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.failAppend = fail
}

func (f *fakeArtifacts) AppendBlob(ctx context.Context, opts ...grpc.CallOption) (grpc.ClientStreamingClient[artifactspb.BlobChunk, artifactspb.BlobStat], error) {
	f.mu.Lock()
	fail := f.failAppend
	f.mu.Unlock()
	if fail {
		return nil, status.Error(codes.Unavailable, "artifacts service unavailable")
	}
	return f.ArtifactsClient.AppendBlob(ctx, opts...)
}

// TestHandleLogChunkRidesOutArtifactsOutage verifies that a transient
// artifacts-service outage does not tear down a target's StreamJobLogs stream:
// handleLogChunk retries persisting a chunk (appendLogWithRetry) and, if the
// outage outlasts the retry budget, drops the chunk and returns nil (so the
// stream continues). Chunks sent after the outage is over are persisted.
func TestHandleLogChunkRidesOutArtifactsOutage(t *testing.T) {
	// Shorten the retry budget so the test is fast.
	origAttempts, origDelay := appendLogAttempts, appendLogRetryDelay
	appendLogAttempts, appendLogRetryDelay = 2, 10*time.Millisecond
	t.Cleanup(func() { appendLogAttempts, appendLogRetryDelay = origAttempts, origDelay })

	real := startArtifactsServer(t)
	db := startDBServer(t)
	fake := &fakeArtifacts{ArtifactsClient: real}
	srv := NewGRPCServer(db, fake, nil, nil, nil, nil)
	ctx := context.Background()

	var received int64
	stampers := map[string]*logLineStamper{}
	emit := time.Date(2026, 12, 23, 10, 0, 0, 0, time.UTC)
	// A chunk that persists fine (artifacts is up).
	if err := srv.handleLogChunk(ctx, 50, &apipb.JobLogMetadata{JobId: 50, StepName: "step0", Stream: apipb.JobLogStream_JOB_LOG_STREAM_STDOUT}, []byte("ok\n"), emit, &received, nil, stampers); err != nil {
		t.Fatalf("handleLogChunk (ok): %v", err)
	}
	// Simulate the artifacts service going down.
	fake.setFailAppend(true)
	// A chunk sent during the outage: the API retries, exhausts the budget,
	// and drops it — but handleLogChunk returns nil, so the stream survives.
	if err := srv.handleLogChunk(ctx, 50, nil, []byte("lost\n"), emit, &received, nil, stampers); err != nil {
		t.Fatalf("handleLogChunk (lost) must not fail the stream: %v", err)
	}
	// The artifacts service recovers.
	fake.setFailAppend(false)
	// A chunk sent after recovery is persisted.
	if err := srv.handleLogChunk(ctx, 50, &apipb.JobLogMetadata{JobId: 50, StepName: "step0", Stream: apipb.JobLogStream_JOB_LOG_STREAM_STDOUT}, []byte("back\n"), emit, &received, nil, stampers); err != nil {
		t.Fatalf("handleLogChunk (back): %v", err)
	}

	// The dropped chunk is absent; the pre- and post-outage chunks are present
	// (each line carries its RFC3339-millis emission stamp).
	wantStamp := emit.UTC().Format(logTimestampLayout) + " │ "
	reader := startAPIServer(t, real, nil, db)
	if got := readLog(t, reader, "50", "step0.log"); got != wantStamp+"ok\n"+wantStamp+"back\n" {
		t.Errorf("step0.log = %q, want %q", got, wantStamp+"ok\n"+wantStamp+"back\n")
	}
	// Every chunk is counted as received, even the dropped one (the RECEIVED
	// counter tracks the RAW bytes, not the stamped ones).
	if want := int64(len("ok\n") + len("lost\n") + len("back\n")); received != want {
		t.Errorf("received = %d, want %d", received, want)
	}
}
