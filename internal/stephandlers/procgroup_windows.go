//go:build windows

package stephandlers

import (
	"fmt"
	"os"
	"os/exec"
	"sync"
	"syscall"
	"unsafe"
)

// Windows leg of the process-tree teardown seam (F-31 §3) — a Job Object
// flagged KILL_ON_JOB_CLOSE.
//
// Same defect as the POSIX leg (forked descendants holding the step's pipes
// defer the step's unwind). Remedy: the step's direct child is assigned into a
// PRIVATE job right after Start; Windows propagates job membership at
// CreateProcess, so EVERY descendant joins the job automatically. When the
// step's context expires the exec machinery invokes cmd.Cancel (overridden
// below), which closes the job handle; KILL_ON_JOB_CLOSE then makes the kernel
// terminate the entire tree atomically — no enumeration, no signalling races,
// immediate. Closing the tree also closes the pipes the descendants held, so
// the tee collectors reach EOF and the step unwounds.
//
// Deliberately NOT released on normal step completion: the worker is a
// per-job process, so the handle closes at worker exit and the tripwire
// harvests any straggling descendants then — uniform with the POSIX leg,
// where a finishing step likewise leaves its group untouched until the target
// winds down. Proactively closing the job at step end would kill
// legitimately-backgrounded work EARLIER than the POSIX counterpart does.
//
// Degradation ladder (each rung warned to the worker's stderr, none fatal):
// job creation or SetInformation fails → expiry falls back to terminating the
// direct child (the pre-§3 posture); adoption fails → the job guards whoever
// joined and the fallback stands by.
//
// House rule honoured: the Win32 surface is declared LOCALLY (constants,
// struct, lazy procs) rather than pulled from golang.org/x/sys — cf.
// internal/agent/detach_windows.go. The struct mirrors the published
// JOBOBJECT_BASIC_LIMIT_INFORMATION layout (SDK / wine winnt.h):
//
//	LARGE_INTEGER PerProcessUserTimeLimit  ; +0
//	LARGE_INTEGER PerJobUserTimeLimit      ; +8
//	DWORD         LimitFlags               ; +16 (8-strided on 64-bit)
//	SIZE_T        MinimumWorkingSetSize    ; +24
//	SIZE_T        MaximumWorkingSetSize    ; +32
//	DWORD         ActiveProcessLimit       ; +40
//	ULONG_PTR     Affinity                 ; +48
//	DWORD         PriorityClass            ; +56
//	DWORD         SchedulingClass          ; +60
//
// (natural alignment pads the 4-byte LimitFlags to the 8-byte stride).
// The layout is pinned by a compile-time size anchor in
// procgroup_anchor_windows_test.go.

const (
	createNewProcessGroupWin uint32 = 0x00000200 // CREATE_NEW_PROCESS_GROUP
	processAllAccessWin      uint32 = 0x001FFFFF // PROCESS_ALL_ACCESS
	jobLimitKillOnJobClose   uint32 = 0x00002000 // JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE
	jobObjBasicLimitInfoIdx  uint32 = 2          // JobObjectBasicLimitInformation
	statusControlCEndExit    uint32 = 0xC000013A // STATUS_CONTROL_C_EXIT
)

// jobObjectBasicLimitInfo mirrors JOBOBJECT_BASIC_LIMIT_INFORMATION (layout
// above).
type jobObjectBasicLimitInfo struct {
	perProcessUserTimeLimit int64  // LARGE_INTEGER
	perJobUserTimeLimit     int64  // LARGE_INTEGER
	limitFlags              uint32 // DWORD (+16, 8-strided)
	minimumWorkingSetSize   uint64 // SIZE_T
	maximumWorkingSetSize   uint64 // SIZE_T
	activeProcessLimit      uint32 // DWORD
	affinity                uint64 // ULONG_PTR
	priorityClass           uint32 // DWORD
	schedulingClass         uint32 // DWORD
}

var (
	kernel32                     = syscall.NewLazyDLL("kernel32.dll")
	procCreateJobObject          = kernel32.NewProc("CreateJobObjectW")
	procSetInformationJobObject  = kernel32.NewProc("SetInformationJobObject")
	procCloseHandle              = kernel32.NewProc("CloseHandle")
	procOpenProcess              = kernel32.NewProc("OpenProcess")
	procAssignProcessToJobObject = kernel32.NewProc("AssignProcessToJobObject")
	procTerminateProcess         = kernel32.NewProc("TerminateProcess")
)

// jobTree is one step's Job Object. Zero-value safe: every method tolerates
// an absent handle (the degraded rungs).
type jobTree struct {
	mu      sync.Mutex
	handle  syscall.Handle // 0 = no usable job (degraded)
	expired bool           // expiry fired (stops late adoption)
}

// prepareProcessTeardown configures cmd pre-Start (spawn attributes, job
// creation/configuration, the context-expiry hook) and returns a linker to
// call immediately after Start succeeds.
func prepareProcessTeardown(cmd *exec.Cmd) func(*exec.Cmd) {
	cmd.SysProcAttr = &syscall.SysProcAttr{CreationFlags: createNewProcessGroupWin}

	jt := &jobTree{}
	if !jt.configure() {
		// Degraded rung: behave as pre-§3 (direct child only).
		cmd.Cancel = func() error { return terminateDirectChild(cmd) }
		return func(*exec.Cmd) {}
	}
	cmd.Cancel = func() error { return jt.onExpire(cmd) }
	return jt.link
}

// configure creates the job and stamps KILL_ON_JOB_CLOSE.
func (jt *jobTree) configure() bool {
	ret, _, _ := procCreateJobObject.Call(0, 0)
	h := syscall.Handle(ret)
	if h == 0 {
		warnProcTree("CreateJobObject failed; shell step degrades to direct-child teardown")
		return false
	}
	info := jobObjectBasicLimitInfo{limitFlags: jobLimitKillOnJobClose}
	ok, _, errno := procSetInformationJobObject.Call(
		uintptr(h),
		uintptr(jobObjBasicLimitInfoIdx),
		uintptr(unsafe.Pointer(&info)),
		uintptr(unsafe.Sizeof(info)),
	)
	if ok == 0 {
		procCloseHandle.Call(uintptr(h))
		warnProcTree(fmt.Sprintf("SetInformationJobObject(KILL_ON_JOB_CLOSE) failed (%v); shell step degrades to direct-child teardown", errno))
		return false
	}
	jt.mu.Lock()
	jt.handle = h
	jt.mu.Unlock()
	return true
}

// link admits the freshly-started child into the job (membership propagates
// to everything the child henceforth creates). Residue theory: descendants
// born inside the microsecond-wide Start→link gap would sit OUTSIDE the job —
// negligible against any realistic deadline, noted for honesty.
func (jt *jobTree) link(cmd *exec.Cmd) {
	jt.mu.Lock()
	h := jt.handle
	stale := jt.expired
	jt.mu.Unlock()
	if h == 0 || stale || cmd.Process == nil || cmd.Process.Pid <= 0 {
		return
	}
	ret, _, errno := procOpenProcess.Call(uintptr(processAllAccessWin), 0, uintptr(cmd.Process.Pid))
	if ret == 0 {
		warnProcTree(fmt.Sprintf("OpenProcess(%d) failed (%v); job adoption skipped", cmd.Process.Pid, errno))
		return
	}
	child := syscall.Handle(ret)
	defer procCloseHandle.Call(uintptr(child))
	if r, _, aerr := procAssignProcessToJobObject.Call(uintptr(h), uintptr(child)); r == 0 {
		warnProcTree(fmt.Sprintf("AssignProcessToJobObject(%d) failed (%v); degrading to direct-child teardown", cmd.Process.Pid, aerr))
	}
}

// onExpire is the context-expiry callback. It does TWO things, deliberately:
//
//  1. Trips the job — closing the handle activates KILL_ON_JOB_CLOSE and the
//     kernel terminates every MEMBER at once (whole tree, atomically).
//  2. Belt-and-suspenders: ALSO terminates the direct child. This closes the
//     expiry-before-adoption race (the context expired before link() pushed
//     the child into the job, so the tripwire never saw it) and doubles as
//     the degraded-posture kill. If the child already fell from (1) the extra
//     call is a harmless no-op.
//
// Returning nil tells the exec machinery "handled it"; the shell handler
// classifies the outcome from ctx.Err(), not from this error.
func (jt *jobTree) onExpire(cmd *exec.Cmd) error {
	jt.mu.Lock()
	h := jt.handle
	if h != 0 {
		jt.handle = 0
		jt.expired = true
		jt.mu.Unlock()
		if r, _, errno := procCloseHandle.Call(uintptr(h)); r == 0 {
			return fmt.Errorf("close job object: %w", errno)
		}
	} else {
		jt.expired = true
		jt.mu.Unlock()
	}
	return terminateDirectChild(cmd)
}

// terminateDirectChild takes the direct child down only (the pre-§3 posture).
// Quiet by design: a child that is already gone (or momentarily
// inaccessible) yields nil rather than a spurious error, since this runs as
// the expiry fallback where "could not prove it died" is indistinguishable
// from "did die".
func terminateDirectChild(cmd *exec.Cmd) error {
	if cmd.Process == nil || cmd.Process.Pid <= 0 {
		return nil
	}
	ret, _, _ := procOpenProcess.Call(uintptr(processAllAccessWin), 0, uintptr(cmd.Process.Pid))
	if ret == 0 {
		return nil // already gone — nothing to salvage
	}
	proc := syscall.Handle(ret)
	defer procCloseHandle.Call(uintptr(proc))
	procTerminateProcess.Call(uintptr(proc), uintptr(statusControlCEndExit))
	return nil
}

// warnProcTree notices degradations on the target's stderr (surface in the
// worker's log stream). Dependency-light on purpose.
func warnProcTree(msg string) {
	fmt.Fprintf(os.Stderr, "warning: proc tree: %s\n", msg)
}
