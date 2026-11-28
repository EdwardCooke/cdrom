//go:build unix

package stephandlers

import (
	"errors"
	"fmt"
	"os/exec"
	"syscall"
)

// POSIX leg of the process-tree teardown seam (F-31 §3).
//
// Defect addressed: a shell step whose command forks descendants (backgrounds
// something, launches a daemon, sleeps in a subshell) leaves those
// descendants holding the step's stdout/stderr pipes. On cancel or timeout the
// naive killer takes only the DIRECT child; the surviving descendants keep the
// pipes open, so the output tee collectors (and thus the step) block until the
// LAST descendant exits naturally — a cancelled job was observed sitting ~4 s
// on a 4-second sleeper although the cancel arrived in ~1 ms. Late terminal
// reports then collide with F-05 immunity and the agent books the child as
// having died abnormally.
//
// Fix: the command joins its OWN process group (Setpgid — the group id equals
// the child's pid). Group membership is inherited across fork/exec, so every
// descendant shares the group REGARDLESS of depth or of whether the
// intermediate shell has already exited (an orphaned background job stays in
// the group until it dies). Tearing the tree down is a single SIGKILL to the
// NEGATED group id, delivered to all members at once; killing them closes the
// pipes they held, so the tee collectors reach EOF and the step unwinds.
//
// Trigger: the exec machinery's context watcher (installed by
// exec.CommandContext) invokes cmd.Cancel exactly once when the step's context
// expires — on cancel or on deadline, and independently of whether Wait has
// returned. We OVERRIDE that hook here so the machinery calls OUR group-killer
// instead of its default direct-child kill. (Because the watcher keys off
// ctx.Done, this also catches the orphan case where the shell exits early and
// only a descendant keeps the pipe open.)
//
// Signal choice: SIGKILL outright. The step's context expiring IS the
// termination decision (cancel or deadline blowout); a polite SIGINT-first
// phase buys nothing the executor cares about, delays stubborn trees, and
// clouds the timing story. (Deliberately contrasts internal/agent/
// detach_linux.go, which SIGINTs the worker's own group because that audience
// is a cooperating supervisor.)
//
// Known boundary: a descendant that DAEMONIZES (calls setsid/setpgid to leave
// the group) opts out of the tree by construction and is left running — the
// usual intent behind daemonizing. Such a process is not part of the step's
// logical footprint.
//
// prepareProcessTeardown configures cmd pre-Start and returns a linker to call
// immediately after Start succeeds. On POSIX the linker is inert (group
// membership is automatic at fork).
func prepareProcessTeardown(cmd *exec.Cmd) func(*exec.Cmd) {
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
	cmd.Cancel = func() error {
		if cmd.Process == nil || cmd.Process.Pid <= 0 {
			return nil // not started (yet); nothing to kill
		}
		err := syscall.Kill(-cmd.Process.Pid, syscall.SIGKILL)
		switch {
		case err == nil:
			return nil
		case errors.Is(err, syscall.ESRCH):
			return nil // group already gone — someone beat us to it
		default:
			// Unexpected (e.g. EPERM). Return nil so the machinery does not
			// synthesize a confusing error; the step's ctx.Err() is the
			// source of truth upstream.
			fmt.Fprintf(cmd.Stderr, "warning: kill process group %d: %v\n", cmd.Process.Pid, err)
			return nil
		}
	}
	return func(*exec.Cmd) {}
}
