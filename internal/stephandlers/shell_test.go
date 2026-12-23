package stephandlers

import (
	"context"
	"errors"
	"log/slog"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"testing"
	"time"

	"google.golang.org/protobuf/types/known/durationpb"

	"cdrom/internal/executor"

	dbpb "cdrom/internal/gen/cdrom/db/v1"
)

// testLogger returns a silent logger so test output stays clean.
func testLogger() *slog.Logger {
	return slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: slog.LevelError}))
}

// stringParam builds a scalar string param value.
func stringParam(s string) *dbpb.ParamValue {
	return &dbpb.ParamValue{String_: s}
}

// stringsParam builds a list-of-strings param value.
func stringsParam(s []string) *dbpb.ParamValue {
	return &dbpb.ParamValue{Strings: s}
}

// shellStep builds a step that runs script in the platform's shell. It invokes
// a shell explicitly (command "sh"/"cmd" with args ["-c"/"/c", script]), which
// is the portable way to run a one-line shell command: a step that sets args
// runs the command directly with those args (no implicit shell), so the same
// spec executes identically on Windows and Linux. The command and args are
// carried in the step's Params map, as the shell handler reads them.
func shellStep(t *testing.T, script string) *dbpb.JobStep {
	t.Helper()
	if runtime.GOOS == "windows" {
		return &dbpb.JobStep{Params: map[string]*dbpb.ParamValue{
			ParamCommand: stringParam("cmd"),
			ParamArgs:    stringsParam([]string{"/c", script}),
		}}
	}
	return &dbpb.JobStep{Params: map[string]*dbpb.ParamValue{
		ParamCommand: stringParam("sh"),
		ParamArgs:    stringsParam([]string{"-c", script}),
	}}
}

// TestExecuteMultiStepInOrder verifies that steps run in order: step 1 writes
// a file and step 2 reads it, so step 2 can only succeed if step 1 ran first.
func TestExecuteMultiStepInOrder(t *testing.T) {
	dir := t.TempDir()
	marker := filepath.Join(dir, "marker.txt")

	spec := &dbpb.JobSpec{Steps: []*dbpb.JobStep{
		shellStep(t, "printf 'step1' > "+shellQuote(marker)),
		shellStep(t, "cat "+shellQuote(marker)+" > "+shellQuote(filepath.Join(dir, "read.txt"))),
	}}
	if err := executor.Execute(context.Background(), spec, testLogger()); err != nil {
		t.Fatalf("Execute: %v", err)
	}
	data, err := os.ReadFile(filepath.Join(dir, "read.txt"))
	if err != nil {
		t.Fatalf("read step 2 output: %v", err)
	}
	if string(data) != "step1" {
		t.Errorf("step 2 read %q, want %q (steps did not run in order)", string(data), "step1")
	}
}

// TestExecuteFailingStepStops verifies that a failing step marks the job
// failed and stops subsequent steps: step 2 fails, so step 3 (which would
// write a file) must not run.
func TestExecuteFailingStepStops(t *testing.T) {
	dir := t.TempDir()
	never := filepath.Join(dir, "never.txt")

	spec := &dbpb.JobSpec{Steps: []*dbpb.JobStep{
		shellStep(t, "exit 0"),
		shellStep(t, "exit 3"),
		shellStep(t, "printf 'ran' > "+shellQuote(never)),
	}}
	err := executor.Execute(context.Background(), spec, testLogger())
	if err == nil {
		t.Fatal("expected an error from the failing step, got nil")
	}
	if _, statErr := os.Stat(never); !os.IsNotExist(statErr) {
		t.Errorf("step 3 ran after a failure: %v exists", never)
	}
}

// TestExecuteEnvVars verifies that a step's environment variables are
// available to the command.
func TestExecuteEnvVars(t *testing.T) {
	dir := t.TempDir()
	out := filepath.Join(dir, "env.txt")

	var step *dbpb.JobStep
	if runtime.GOOS == "windows" {
		step = &dbpb.JobStep{
			Params: map[string]*dbpb.ParamValue{
				ParamCommand: stringParam("cmd"),
				ParamArgs:    stringsParam([]string{"/c", "echo %MY_VAR% > " + shellQuote(out)}),
			},
			Env: map[string]string{"MY_VAR": "hello"},
		}
	} else {
		step = &dbpb.JobStep{
			Params: map[string]*dbpb.ParamValue{
				ParamCommand: stringParam("sh"),
				ParamArgs:    stringsParam([]string{"-c", `printf '%s' "$MY_VAR" > ` + shellQuote(out)}),
			},
			Env: map[string]string{"MY_VAR": "hello"},
		}
	}
	if err := executor.Execute(context.Background(), &dbpb.JobSpec{Steps: []*dbpb.JobStep{step}}, testLogger()); err != nil {
		t.Fatalf("Execute: %v", err)
	}
	data, err := os.ReadFile(out)
	if err != nil {
		t.Fatalf("read env output: %v", err)
	}
	if got := strings.TrimSpace(string(data)); got != "hello" {
		t.Errorf("env var = %q, want %q", got, "hello")
	}
}

// TestExecuteWorkdir verifies that a step runs in its working directory.
func TestExecuteWorkdir(t *testing.T) {
	dir := t.TempDir()
	sub := filepath.Join(dir, "sub")
	if err := os.Mkdir(sub, 0o755); err != nil {
		t.Fatalf("mkdir: %v", err)
	}
	// The command writes "here" using a relative path; it must land in the
	// step's workdir, not the process's current directory.
	step := shellStep(t, "printf 'here' > relative.txt")
	step.Workdir = sub
	if err := executor.Execute(context.Background(), &dbpb.JobSpec{Steps: []*dbpb.JobStep{step}}, testLogger()); err != nil {
		t.Fatalf("Execute: %v", err)
	}
	if _, err := os.Stat(filepath.Join(sub, "relative.txt")); err != nil {
		t.Errorf("expected relative.txt in workdir %s: %v", sub, err)
	}
}

// TestExecutePerStepTimeout verifies that a step exceeding its timeout is
// terminated and reported as a timeout. The step is the long-running process
// directly (no shell wrapper) so killing it is clean and leaves no orphaned
// child holding the inherited output pipes.
func TestExecutePerStepTimeout(t *testing.T) {
	var step *dbpb.JobStep
	if runtime.GOOS == "windows" {
		// ping is the portable Windows sleep idiom (timeout needs a console).
		step = &dbpb.JobStep{Params: map[string]*dbpb.ParamValue{
			ParamCommand: stringParam("ping"),
			ParamArgs:    stringsParam([]string{"-n", "6", "127.0.0.1"}),
		}}
	} else {
		step = &dbpb.JobStep{Params: map[string]*dbpb.ParamValue{
			ParamCommand: stringParam("sleep"),
			ParamArgs:    stringsParam([]string{"5"}),
		}}
	}
	step.Timeout = durationpb.New(100 * time.Millisecond)

	start := time.Now()
	err := executor.Execute(context.Background(), &dbpb.JobSpec{Steps: []*dbpb.JobStep{step}}, testLogger())
	elapsed := time.Since(start)
	if err == nil {
		t.Fatal("expected a timeout error, got nil")
	}
	if !strings.Contains(err.Error(), "timed out") {
		t.Errorf("error = %q, want a timeout error", err)
	}
	if !errors.Is(err, executor.ErrTimeout) {
		t.Errorf("error = %q, want it to wrap executor.ErrTimeout", err)
	}
	if elapsed >= 5*time.Second {
		t.Errorf("step was not terminated at its timeout (elapsed %s)", elapsed)
	}
}

// TestExecuteJobLevelTimeout verifies that a job-level timeout (spec.Timeout)
// terminates a step that has no per-step timeout of its own (F-03): the
// command is killed when the job's deadline expires and the error wraps
// executor.ErrTimeout, so the target reports the job as timed_out.
func TestExecuteJobLevelTimeout(t *testing.T) {
	var step *dbpb.JobStep
	if runtime.GOOS == "windows" {
		step = &dbpb.JobStep{Params: map[string]*dbpb.ParamValue{
			ParamCommand: stringParam("ping"),
			ParamArgs:    stringsParam([]string{"-n", "6", "127.0.0.1"}),
		}}
	} else {
		step = &dbpb.JobStep{Params: map[string]*dbpb.ParamValue{
			ParamCommand: stringParam("sleep"),
			ParamArgs:    stringsParam([]string{"5"}),
		}}
	}
	// No per-step timeout: only the job-level timeout applies.
	spec := &dbpb.JobSpec{
		Timeout: durationpb.New(150 * time.Millisecond),
		Steps:   []*dbpb.JobStep{step},
	}

	start := time.Now()
	err := executor.Execute(context.Background(), spec, testLogger())
	elapsed := time.Since(start)
	if err == nil {
		t.Fatal("expected a timeout error, got nil")
	}
	if !errors.Is(err, executor.ErrTimeout) {
		t.Errorf("error = %q, want it to wrap executor.ErrTimeout", err)
	}
	if !strings.Contains(err.Error(), "timed out") {
		t.Errorf("error = %q, want a timeout error", err)
	}
	if elapsed >= 5*time.Second {
		t.Errorf("step was not terminated at the job's timeout (elapsed %s)", elapsed)
	}
}

// TestExecuteShellOverride verifies that a step with a Shell set runs through
// that shell: the target executes `<shell> <args> <command>`, passing the
// command as the final argument to the shell. The script uses shell features
// ($VAR expansion) that only work when a shell is actually involved, so the
// test proves the shell override is honored.
func TestExecuteShellOverride(t *testing.T) {
	dir := t.TempDir()
	out := filepath.Join(dir, "out.txt")

	var step *dbpb.JobStep
	if runtime.GOOS == "windows" {
		step = &dbpb.JobStep{
			Params: map[string]*dbpb.ParamValue{
				ParamShell:   stringParam("cmd"),
				ParamArgs:    stringsParam([]string{"/c"}),
				ParamCommand: stringParam("echo %MY_VAR% > " + shellQuote(out)),
			},
			Env: map[string]string{"MY_VAR": "via-shell"},
		}
	} else {
		step = &dbpb.JobStep{
			Params: map[string]*dbpb.ParamValue{
				ParamShell:   stringParam("sh"),
				ParamArgs:    stringsParam([]string{"-c"}),
				ParamCommand: stringParam(`printf '%s' "$MY_VAR" > ` + shellQuote(out)),
			},
			Env: map[string]string{"MY_VAR": "via-shell"},
		}
	}
	if err := executor.Execute(context.Background(), &dbpb.JobSpec{Steps: []*dbpb.JobStep{step}}, testLogger()); err != nil {
		t.Fatalf("Execute: %v", err)
	}
	data, err := os.ReadFile(out)
	if err != nil {
		t.Fatalf("read shell output: %v", err)
	}
	if got := strings.TrimSpace(string(data)); got != "via-shell" {
		t.Errorf("shell output = %q, want %q (shell override not honored)", got, "via-shell")
	}
}

// TestExecuteDefaultShell verifies that a shell step that sets no "shell" param
// and no "args" runs its command through the target OS's default shell
// (F-21.1.2): the command is a one-line shell command, so the `>` redirection
// in it is interpreted by the shell and the output file is created. If the
// command were executed directly (no shell), the redirection would be passed
// literally to the binary and no file would be created. On Windows the default
// shell is pwsh (PowerShell Core) when it is on the PATH, else powershell
// (Windows PowerShell); the command and assertion are written to work in both
// sh and PowerShell.
func TestExecuteDefaultShell(t *testing.T) {
	dir := t.TempDir()
	out := filepath.Join(dir, "out.txt")

	// A one-line shell command with no args and no shell param: the `>`
	// redirection only works when a shell parses the command.
	step := &dbpb.JobStep{Params: map[string]*dbpb.ParamValue{
		ParamCommand: stringParam(`printf 'via-default-shell' > ` + shellQuote(out)),
	}}
	if err := executor.Execute(context.Background(), &dbpb.JobSpec{Steps: []*dbpb.JobStep{step}}, testLogger()); err != nil {
		t.Fatalf("Execute: %v", err)
	}
	data, err := os.ReadFile(out)
	if err != nil {
		t.Fatalf("read default-shell output: %v (the command was not run through a shell)", err)
	}
	// Strip a UTF-8 BOM (pwsh may write one) before comparing, so the
	// assertion holds whether the default shell is bash, sh, or PowerShell.
	got := strings.TrimSpace(strings.TrimPrefix(string(data), "\ufeff"))
	if got != "via-default-shell" {
		t.Errorf("default-shell output = %q, want %q", got, "via-default-shell")
	}
}

// TestWindowsDefaultShellInvocation verifies the Windows default-shell
// selection: pwsh (PowerShell Core) is used when it is on the PATH, and
// powershell (Windows PowerShell) is the fallback when it is not. The lookup
// is injected so the test runs on any platform.
func TestWindowsDefaultShellInvocation(t *testing.T) {
	// pwsh is on the PATH: use it.
	found := func(string) (string, error) { return "/usr/bin/pwsh", nil }
	if exe, args := windowsDefaultShellInvocation("echo hi", found); exe != "pwsh" || len(args) != 2 || args[0] != "-Command" || args[1] != "echo hi" {
		t.Errorf("with pwsh on PATH: got (%q, %v), want (pwsh, [-Command echo hi])", exe, args)
	}
	// pwsh is not on the PATH: fall back to powershell.
	notFound := func(string) (string, error) { return "", errors.New("not found") }
	if exe, args := windowsDefaultShellInvocation("echo hi", notFound); exe != "powershell" || len(args) != 2 || args[0] != "-Command" || args[1] != "echo hi" {
		t.Errorf("without pwsh on PATH: got (%q, %v), want (powershell, [-Command echo hi])", exe, args)
	}
}

// TestUnixDefaultShellInvocation verifies the Unix default-shell selection:
// bash is used when it is on the PATH, and sh is the fallback when it is not.
// The lookup is injected so the test runs on any platform.
func TestUnixDefaultShellInvocation(t *testing.T) {
	// bash is on the PATH: use it.
	found := func(string) (string, error) { return "/bin/bash", nil }
	if exe, args := unixDefaultShellInvocation("echo hi", found); exe != "bash" || len(args) != 2 || args[0] != "-c" || args[1] != "echo hi" {
		t.Errorf("with bash on PATH: got (%q, %v), want (bash, [-c echo hi])", exe, args)
	}
	// bash is not on the PATH: fall back to sh.
	notFound := func(string) (string, error) { return "", errors.New("not found") }
	if exe, args := unixDefaultShellInvocation("echo hi", notFound); exe != "sh" || len(args) != 2 || args[0] != "-c" || args[1] != "echo hi" {
		t.Errorf("without bash on PATH: got (%q, %v), want (sh, [-c echo hi])", exe, args)
	}
}

// TestExecuteDefaultShellWithArgsRunsDirectly verifies that a shell step that
// sets "args" (no shell) still runs the command directly with those args (no
// shell): the `>` redirection in the args is passed to the binary literally,
// so no output file is created. This is the explicit-invocation path that
// keeps the no-implicit-shell contract for a step that constructs its own
// invocation.
//
// Linux-only: the redirection semantics are unambiguous with /bin/echo, and
// Windows has no standalone `echo` binary (it is a cmd builtin).
func TestExecuteDefaultShellWithArgsRunsDirectly(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("no standalone echo binary on Windows")
	}
	dir := t.TempDir()
	out := filepath.Join(dir, "out.txt")

	step := &dbpb.JobStep{Params: map[string]*dbpb.ParamValue{
		ParamCommand: stringParam("echo"),
		ParamArgs:    stringsParam([]string{"hi", ">", out}),
	}}
	if err := executor.Execute(context.Background(), &dbpb.JobSpec{Steps: []*dbpb.JobStep{step}}, testLogger()); err != nil {
		t.Fatalf("Execute: %v", err)
	}
	if _, err := os.Stat(out); !os.IsNotExist(err) {
		t.Errorf("expected no output file (command ran directly with args, no shell), but %s exists (err=%v)", out, err)
	}
}

// TestExecuteNoShellByDefault verifies that a step without a Shell runs the
// command directly (no implicit shell): the `>` redirection in the arguments
// is passed to the binary literally rather than being interpreted by a shell,
// so no output file is created. If the executor wrapped the command in a
// shell, the file would exist.
//
// Linux-only: the redirection semantics are unambiguous with /bin/echo, and
// Windows has no standalone `echo` binary (it is a cmd builtin), so the same
// assertion cannot be made portably. The no-shell-by-default contract is the
// pre-existing behavior; the shell override is covered portably by
// TestExecuteShellOverride.
func TestExecuteNoShellByDefault(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("no standalone echo binary on Windows; see TestExecuteShellOverride")
	}
	dir := t.TempDir()
	out := filepath.Join(dir, "out.txt")

	step := &dbpb.JobStep{Params: map[string]*dbpb.ParamValue{
		ParamCommand: stringParam("echo"),
		ParamArgs:    stringsParam([]string{"$(pwd)", ">", out}),
	}}
	if err := executor.Execute(context.Background(), &dbpb.JobSpec{Steps: []*dbpb.JobStep{step}}, testLogger()); err != nil {
		t.Fatalf("Execute: %v", err)
	}
	if _, err := os.Stat(out); !os.IsNotExist(err) {
		t.Errorf("expected no output file (command ran without a shell), but %s exists (err=%v)", out, err)
	}
}

// shellQuote quotes a path for use inside a shell script, portably.
func shellQuote(path string) string {
	if runtime.GOOS == "windows" {
		return `"` + path + `"`
	}
	return "'" + strings.ReplaceAll(path, "'", `'\''`) + "'"
}

// recordingSink is an executor.LogSink that records the step output it is
// given, so a test can assert the shell handler streamed a step's stdout and
// stderr to the sink (F-02).
type recordingSink struct {
	mu     sync.Mutex
	stdout []string
	stderr []string
}

func (s *recordingSink) WriteStepOutput(stepName string, stream string, data []byte, at time.Time) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if stepName != "step0" {
		return
	}
	switch stream {
	case executor.StreamStdout:
		s.stdout = append(s.stdout, string(data))
	case executor.StreamStderr:
		s.stderr = append(s.stderr, string(data))
	}
}

// TestExecuteStreamsOutputToSink verifies that when the step's context carries
// a LogSink, the shell handler captures the command's stdout and stderr and
// streams them to the sink (attributed to the step), in addition to writing
// them to the target's local streams.
func TestExecuteStreamsOutputToSink(t *testing.T) {
	sink := &recordingSink{}

	var step *dbpb.JobStep
	if runtime.GOOS == "windows" {
		step = &dbpb.JobStep{Params: map[string]*dbpb.ParamValue{
			ParamShell:   stringParam("cmd"),
			ParamArgs:    stringsParam([]string{"/c"}),
			ParamCommand: stringParam(`echo out && echo err 1>&2`),
		}}
	} else {
		step = &dbpb.JobStep{Params: map[string]*dbpb.ParamValue{
			ParamShell:   stringParam("sh"),
			ParamArgs:    stringsParam([]string{"-c"}),
			ParamCommand: stringParam(`echo out; echo err >&2`),
		}}
	}

	ctx := executor.ContextWithLogSink(context.Background(), sink)
	if err := executor.Execute(ctx, &dbpb.JobSpec{Steps: []*dbpb.JobStep{step}}, testLogger()); err != nil {
		t.Fatalf("Execute: %v", err)
	}

	sink.mu.Lock()
	defer sink.mu.Unlock()
	if got := strings.Join(sink.stdout, ""); !strings.Contains(got, "out") {
		t.Errorf("sink stdout = %q, want it to contain %q", got, "out")
	}
	if got := strings.Join(sink.stderr, ""); !strings.Contains(got, "err") {
		t.Errorf("sink stderr = %q, want it to contain %q", got, "err")
	}
}

// TestExecuteNoSinkStillRuns verifies that a job with no LogSink in the
// context still runs (output is only written to the target's local streams).
func TestExecuteNoSinkStillRuns(t *testing.T) {
	step := shellStep(t, "echo hi")
	if err := executor.Execute(context.Background(), &dbpb.JobSpec{Steps: []*dbpb.JobStep{step}}, testLogger()); err != nil {
		t.Fatalf("Execute: %v", err)
	}
}

// The descendant-tree tests below pin F-31 §3: a shell step whose command
// forks descendants must unwind PROMPTLY on timeout/cancel — the descendants
// hold the step's output pipes, and pre-§3 the step sat until the LAST
// descendant exited naturally (~30 s on a 30 s sleeper). A LogSink is
// REQUIRED in these tests: without one the handler inherits the target's
// streams (no pipes), and the pipe-holding pathology cannot occur.

// TestExecuteTimeoutKillsDescendantTree cancels a step whose command
// BACKGROUNDs a long-lived descendant ({ touch started; sleep 30; touch
// finished }). Proof of the tree kill is filesystem-based (immune to
// zombie/reaping subtleties): the descendant's "started" marker must exist
// (it truly ran), and its "finished" marker must ABSENCE (it never slept out
// its 30 s — it was killed with the tree). Elapsed time must be far inside
// the descendant's life.
func TestExecuteTimeoutKillsDescendantTree(t *testing.T) {
	dir := t.TempDir()
	started := filepath.Join(dir, "started")
	finished := filepath.Join(dir, "finished")

	script := "{ touch " + shellQuote(started) + "; sleep 30; touch " + shellQuote(finished) + "; } & echo bg-launched"
	if runtime.GOOS == "windows" {
		// Fire-and-forget descendant (no markers — cmd quote-splicing for
		// them is brittle); the latency + classification assertions still
		// discriminate the fix.
		script = `start /b cmd /c "ping -n 31 127.0.0.1 >nul" & echo bg-launched`
	}
	step := shellStep(t, script)
	step.Timeout = durationpb.New(500 * time.Millisecond)

	sink := &recordingSink{}
	ctx := executor.ContextWithLogSink(context.Background(), sink)

	start := time.Now()
	err := executor.Execute(ctx, &dbpb.JobSpec{Steps: []*dbpb.JobStep{step}}, testLogger())
	elapsed := time.Since(start)

	if err == nil {
		t.Fatal("expected a timeout error, got nil")
	}
	if !errors.Is(err, executor.ErrTimeout) {
		t.Errorf("error = %q, want it to wrap executor.ErrTimeout (classification must survive the orphan case)", err)
	}
	if elapsed >= 2*time.Second {
		t.Errorf("step did not unwind promptly (elapsed %s; a 30 s descendant held the pipes)", elapsed)
	}
	if runtime.GOOS != "windows" {
		if _, serr := os.Stat(started); serr != nil {
			t.Errorf("descendant never started (missing %s): %+v", started, serr)
		}
		if _, ferr := os.Stat(finished); !os.IsNotExist(ferr) {
			t.Errorf("descendant SURVIVED to completion (%s exists): the tree was not killed", finished)
		}
	}
}

// TestExecuteTimeoutKillsForegroundDescendant reproduces the OBSERVED e2e
// symptom exactly: a step that echos then sleeps (sh -c 'echo fg-start;
// sleep 30'), cancelled mid-sleep. Pre-§3 the direct child (sh) died but its
// child (sleep) kept the pipe open and the step waited ~30 s; post-§3 the
// whole group/tree goes at once. The sink must have captured "fg-start" —
// proof the step genuinely ran and streamed before the kill.
func TestExecuteTimeoutKillsForegroundDescendant(t *testing.T) {
	var step *dbpb.JobStep
	if runtime.GOOS == "windows" {
		step = &dbpb.JobStep{Params: map[string]*dbpb.ParamValue{
			ParamCommand: stringParam("cmd"),
			ParamArgs:    stringsParam([]string{"/c", "@echo fg-start & ping -n 31 127.0.0.1 >nul"}),
		}}
	} else {
		step = &dbpb.JobStep{Params: map[string]*dbpb.ParamValue{
			ParamCommand: stringParam("sh"),
			ParamArgs:    stringsParam([]string{"-c", "echo fg-start; sleep 30"}),
		}}
	}
	step.Timeout = durationpb.New(500 * time.Millisecond)

	sink := &recordingSink{}
	ctx := executor.ContextWithLogSink(context.Background(), sink)

	start := time.Now()
	err := executor.Execute(ctx, &dbpb.JobSpec{Steps: []*dbpb.JobStep{step}}, testLogger())
	elapsed := time.Since(start)

	if err == nil {
		t.Fatal("expected a timeout error, got nil")
	}
	if !errors.Is(err, executor.ErrTimeout) {
		t.Errorf("error = %q, want it to wrap executor.ErrTimeout", err)
	}
	if elapsed >= 2*time.Second {
		t.Errorf("step did not unwind promptly (elapsed %s; the descendant held the pipes)", elapsed)
	}
	sink.mu.Lock()
	streamed := strings.Join(sink.stdout, "")
	sink.mu.Unlock()
	if !strings.Contains(streamed, "fg-start") {
		t.Errorf("sink stdout = %q, want it to contain %q (the step must have run before the kill)", streamed, "fg-start")
	}
}
