# F-31 — Deferred refactors & known bugs

Tracking sheet for work consciously parked during the F-30 epic: items that
are understood, mitigated where worth it, and deliberately NOT tackled in
the F-30 slices (they would enlarge blast radius without advancing the
topology goals). Nothing here blocks F-30.4 Slices 2–3.

## Items

### 1. Pipeline definitions deserve their own table (parked 2026-11-10)

**Today.** F-08 stores pipeline *definitions* as ordinary `Job` rows
(`run_id IS NULL AND pipeline_id IS NOT NULL`); triggering a run clones them
into concrete run-instance rows. Definitions are never work items, yet they
carry `status = pending` perpetually, so they were offered to every agent's
poll path (`ListPendingByGroup` returns all pending rows matching
group-or-environment) and DECLINED by `StartJobExecution`'s definition-row
guard — a wasted RPC + a guaranteed decline, per agent, per second, per
deployed pipeline.

**Interim mitigation (landed 2026-11-10).** The exclusion moved UP to the
QUERY: `ListPendingByGroup` now adds
`WHERE (run_id IS NOT NULL OR pipeline_id IS NULL)` — definition rows never
reach the pull path at all. `StartJobExecution`'s definition-row guard
remains as the authoritative edge-case cover (other start origins). Cost of
the mitigation: essentially zero; benefit: the agent's steady-state poll
noise scales with real work items only. Documented in the handler + the
`db.proto` RPC comment.

**Future story (THIS ITEM).** Give definitions a home of their own — a
dedicated table (say `pipeline_definitions` / `job_definitions`) instead of
piggybacking on `jobs`. Scope sketch, deliberately unbuilt:

- Schema migration (AutoMigrate additions; populate from existing rows;
  retire the dual-use of `Job` for definitions — no backwards compat per
  project policy, but the MIGRATION itself must preserve installed systems).
- Versioning interplay (F-11): a pipeline version's frozen job list is
  currently expressed over definition-shaped `Job` rows; the clone-on-run
  path (`CreateRun`) would rewrite against the new tables.
- Surface ripple: `GET /api/pipelines/{id}` job preview, the UI's pipeline
  editor, label owners (F-29), and the config-as-code importer (F-21) all
  treat definitions as jobs today.
- Acceptance idea: a definition row no longer EXISTS in `jobs`; the poll
  path needs no special casing (the WHERE clause disappears); e2e 15
  (external sourcing) + 01/07 (runs) stay green untouched.

**LANDED (2026-11-14).** Definitions now live in their own table
(`job_definitions`, model `JobDefinition` — pipeline-scoped, unique
`(pipeline_id, key)` LIVE identity via the supplemental
`uk_job_definition_live_identity` index, labels homed under owner type
`job_definition`). Evidence:

- **ACCEPTANCE MET.** A definition row no longer exists in `jobs` — pinned
  by `TestJobDefinitionsLiveInTheirOwnTable` (creates a pipeline with
  definitions; asserts the row in `job_definitions` AND zero
  definition-shaped rows in `jobs`). The poll path's special casing is
  GONE: `ListPendingByGroup`'s `WHERE (run_id IS NOT NULL OR pipeline_id IS
  NULL)` and `StartJobExecution`'s definition-row guard are both retired
  (comments mark the gravesites).
- **No legacy migration (DECIDED 2026-11-14).** There is no installed
  system to preserve; per the no-backwards-compatibility stance the split
  ships as-is — a promotion migration was authored and removed on
  direction.
- **Surface redirected.** Create/Update/Delete pipeline, Get/List pipeline,
  the F-11 snapshot builders, the run-clone path (`runDefinitionFor`
  bridges definitions into the cloner's traditional Job-shaped form via
  `pseudoJobFromDefinition` — the split is a STORAGE matter, not a
  clone-semantics matter), and `CreateJob`'s add-definition branch (which
  now forges a `JobDefinition` row and responds in the job's wire form).
  `GetJob` round-trips a definition id transparently (jobs first, then
  definitions — pinned by `TestGetJobRoundTripServesDefinitions`), so the
  API's `POST /api/jobs` (pipeline-linked) contract regresses nothing.
- **Bonus invariant ENFORCED.** The legacy world permitted duplicate
  definition keys per pipeline (documented F-08 uniqueness, unenforced);
  the new table's live-unique index makes it a save-time error.
- **Certified.** Full `make e2e` green on the sealed tree (archive
  `20261114-053917-shared`, EXIT=0 — the seal on the FINAL, migration-trimmed
  tree; an intermediate seal `20261114-050448-shared` preceded the trim) —
  e2e 15 (external sourcing) + 01/07 (runs) untouched; scenario 02's wait
  hardened to a wide-budget fixed string (a knife-edge 30-ms miss on a
  cold-boot run exposed the flat 20 s default; the property under test —
  REST status 6 — is unchanged).

(The INTERIM MITIGATION's query clause and the start guard described above
were the two special-casings; both are obsolete with the split.)

### 2. F-16 "phantom" premature concurrency-slot release — ROOT CAUSED & FIXED (2026-11-11)

**History.** Parked 2026-11-10 as a load-triggered Heisenbug: a RUNNING job's
concurrency slot seemingly released while it still ran (a queued job on the
SAME key admitted seconds after being held), three sightings, never
instrumented. Tripwire: `scripts/e2e/12-metrics.sh` §2d's hard assertion
(`queued.finished_at >= holder.started_at + 60 s`).

**ROOT CAUSE (witnessed 2026-11-11, quiet standalone run, two rounds).** The
slot was never released early — **the queue job was started WITHOUT EVER
PAYING FOR IT.** The toll was charged only on the SCHEDULER's dispatch path
(`tryAdmit` → `AcquireJobSlots`); the agent's PULL path
(`ListPendingByGroup` offers every pending job → `StartJobExecution`) knew
nothing of admission, and `StartJobExecution` never checked
`concurrency_admitted` — it happily created the execution and flipped the
job to running. Witnessed rows: queue jobs started 1–6 s into the holder's
60 s sleep with `concurrency_admitted=0, admitted_at=NULL`, while the
scheduler's own log showed it had HELD them (`blocked_by=[key]`). The
"scheduling" was the agent's 1 s poll sniping the job. (Collateral casualty:
the tripwire itself had been theater — the API's object-form `Timestamp`
marshaling shattered the one-liner parsers, and the resulting empty-operands
comparison ERRORED, which the enclosing `if` swallowed as false; repaired
with a strict `ts_epoch` evaluator that refuses unusable timestamps.)

**FIX (landed 2026-11-11).** The toll moved INTO the start:
`StartJobExecution` charges the job's slots inside its own transaction
(shared core `acquireSlotsTx`, idempotent when already admitted — the
scheduler's pre-admission or a fan-out sibling pays once), so NO origin
(scheduler push, agent pull, rerun) can start a job unadmitted. A blocked
start declines `Started:false` (the job stays pending; the admission loop's
push delivers promptly on release, and the agent's poll retries harmlessly).
The duplicate-episode guard was pulled into the same transaction (atomic
with the insert). Regression-locked by
`TestStartJobExecutionPaysTheConcurrencyToll` (holder pays → sharer declined
while held → sharer admitted after release). Doctrine corrected in
AGENTS.md (the admission loop is no longer "the single dispatch path").

**Residual caveat.** True premature RELEASE (a slot freed while the holder
still runs) remains theoretically possible (release-path idempotence is not
yet proven under adversarial races) — but every sighting to date is explained
by the uncharged-admission flaw above. The 12-metrics tripwire stays armed;
a future breach with `concurrency_admitted=1` on the violator would indict
the release path instead.

### 3. Shell steps honour cancellation LAZILY (grandchildren hold the pipe) — LANDED (2026-11-14)

**Symptom (witnessed 2026-11-11, F-30.4 Slice 2 e2e authoring).** Cancelling
a running `shell` step whose command forks descendants (e.g.
`sh -c "...; sleep 4"`) does NOT stop the step promptly: the step's
`exec.CommandContext` kills the DIRECT child (the `sh`), but the forked
descendants SURVIVE (different process group; POSIX `CommandContext` kills
only the immediate child) and KEEP HOLDING THE STEP'S STDOUT PIPE, so the
handler's `cmd.Wait()` blocks until the last descendant exits naturally.
Witnessed: cancellation relayed at t+~1 ms; the step unwound only at the
sleeper's NATURAL expiry (~4 s later). Collateral effects: the worker's
terminal report lands after the job is already `cancelled` in the DB and is
rejected (`PermissionDenied: job is no longer running; its token is
invalid` — the token validity gate honors the terminal state), leaving the
job's status to the API's reconciliation (correct outcome, noisy path); and
the agent books the child as `died abnormally` (exit code 3 is the worker's
HONEST classification — the job WAS cancelled — but the report never
arrived).

**Impact.** Functional CORRECTNESS HOLDS (the job ends cancelled; the
report's rejection is by-design F-05 immunity). What is lost: PROMPTNESS
(cancellation latency = the longest-surviving descendant's remaining wall
clock) and cleanliness (duplicate/confusing terminal noise). Long-descendant
steps (compilers spawning workers, `tee`s, daemons) amplify it.

**Mitigation shipped (2026-11-11).** None beyond the e2e disclosure
(`scripts/e2e/26-supervision-channel.sh` uses a SHORT sleeper and flags the
wart). The agent's cancellation REMAINS non-destructive (relayed notice +
poll authority) — the fix below is about the STEP reacting faster, not the
agent forcing it.

**Proposed fix (THIS ITEM).** Kill the step's ENTIRE PROCESS GROUP on
cancellation/timeout: put the shell in its own group (POSIX `SysProcAttr{
Setpgid: true }`; Windows `CREATE_NEW_PROCESS_GROUP`), and on context
expiry walk `/proc` (or `syscall.Kill(-pgid, SIGKILL)`) to terminate the
whole group before `Wait`. Portability care: Windows has no pgid-equivalent
primitive (would need Job Objects — `AssignProcessToJobObject` with
`KILL_ON_JOB_CLOSE`); factor the platform primitive behind a tiny interface
so the unix leg ships now and the Windows leg follows. Blast radius:
`internal/stephandlers/shell.go` only (the handler already distinguishes
`ctx.Err()==DeadlineExceeded` for the timeout path).

Deferred BECAUSE: it is orthogonal to F-30.4's topology goals (the channel
works identically; the wart merely stretches the cancel demo's wall clock),
touches the cross-platform requirement (Windows Job Object leg), and risks
changing behaviour of LONG-DESCENDANT steps that operators may rely on
today (a daemon that SHOULD survive its launcher would now be collected).

**LANDED (2026-11-14).** Shell steps now kill their ENTIRE process tree on
cancel/timeout. Mechanism: the step's command joins its OWN process group
(unix `SysProcAttr.Setpgid`; Windows `CREATE_NEW_PROCESS_GROUP`), and the
standard library's context-monitor hook — the handler's OVERRIDE of
`cmd.Cancel` — tears the group down outright (unix: `SIGKILL` to the
negative pid; Windows: closing a Job Object handle flagged
`JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE`, which the kernel enforces atomically
over every assigned member). Wiring lives in
`internal/stephandlers/procgroup_unix.go` / `procgroup_windows.go`
(platform-split, anchored by the Win32-layout size test
`procgroup_anchor_windows_test.go` — `JOBOBJECT_BASIC_LIMIT_INFORMATION`
is 64 bytes) and hooks into `shell.go` at `Start`. Killing OUTFRIGHT
(SIGKILL/close-handle) rather than cooperatively (SIGTERM/interrupt) is
deliberate: the deadline has ALREADY passed, and a hung grandchild must not
be able to veto the unwind. Group membership survives fork/exec, so
grandchildren inherit it; a deliberate DAEMONIZER (`setsid`/double-fork)
opts out BY CONSTRUCTION and is documented as surviving — the blast-radius
risk noted above is accepted as an explicit escape hatch, not a hole.

Evidence:

- **DISCRIMINATOR TESTS PINNED** (`internal/stephandlers/shell_test.go`,
  both pass in ~0.5 s under `-race`; pre-fix they would have sat ~30 s):
  `TestExecuteTimeoutKillsDescendantTree` backgrounds a 30 s descendant and
  proves the FILESYSTEM witness — the descendant's `started` marker exists
  (it truly ran) and its `finished` marker is ABSENT (killed, never slept
  out its life) — plus the honest `Executor.ErrTimeout` CLASSIFICATION
  surviving the orphan case; `TestExecuteTimeoutKillsForegroundDescendant`
  replays the OBSERVED e2e symptom (`echo fg-start; sleep 30`, cancelled
  mid-sleep) and additionally proves the step STREAMED before dying (the
  sink captured `fg-start`).
- **E2E STRENGTHENED** (`scripts/e2e/26-supervision-channel.sh` part B):
  the disclosed short-sleeper workaround is RETIRED — the sleeper is now
  full-life (30 s) and a HARD unwound-window assertion demands the job
  reach its terminal cancelled state < 15 s after the cancel issue (far
  under the ~28 s the sleeper still owed). The tolerant log probes were
  moved OUTSIDE the measured window (they carry 15 s patience budgets that
  would inflate it under the harness's log pathology).
- **Battery.** `go build ./...`, `go vet ./...`, race-unit suites across
  the execution layer, and the mandated `GOOS=windows` / `GOOS=darwin`
  cross-compiles of `./cmd/...` all green.

### 4. Duplicate agent names clash destructively (twins sabotage each other) — LANDED (2026-11-28; upgraded to the SHARED NAME LEASE, HA-ready, 2026-12-05)

**Situation (analysed 2026-11-12).** The agent name is the SOLE identity
axis across registration, credential binding (F-30.3), the API's
`watchers`/`live` maps, execution attribution, step-barrier coordinates,
the supervision channel's resume-admission lane (F-30.4), fan-out
derivation, audit, and metric labels. Two agents registering the same
name in the same group (e.g. two k8s pods sharing an `agent_name`
environment variable for "HA") are treated as ONE entity, and the
interaction is destructive:

- **Push-lane flapping.** `WatchJobs` keys `s.watchers` by name; the second
  twin EVICTS the first stream (the "replace the stale one" branch), the
  victim sees the close, reopens, and evicts the winner — endless
  ping-pong, and during each gap neither twin reliably receives nudges.
- **Pull-lane race.** Both twins poll `ListPendingJobs(group)` every second
  and call `StartJobExecution(name=N)`. Deduplication is per-process only
  (the launch ledger); across processes the unique ACTIVE-coordinate index
  (F-30.4 Slice 3, landed 2026-11-12) REFUSES a second ACTIVE execution for
  the same coordinate — and twins share the coordinate (same name!), so the
  DATA-INTEGRITY face is now covered: the first twin's start wins, the
  second's is declined routinely (episode guard, or the index on the raced
  edge). Likewise the register-time BLIND `AbandonAgentExecutions` was
  RETIRED in Slice 3 (the agent is the oracle of its own lineage — it adopts
  orphans, it does not burn them), so the registration-storm face softened:
  a twin's registration no longer destroys the sibling's running
  executions. WHAT REMAINS (and keeps this item open): the push-lane
  eviction FLAPPING (watchers keyed by name), the attribution MERGING
  (one logical seat, inseparable forensics), and the metric-label COLLISION
  (identical `cdrom_agent_*` series).
- **Registration storms.** `RegisterAgent` UNCONDITIONALLY calls
  `AbandonAgentExecutions(N)` (restart semantics: "will not resume what it
  ran before"). Either twin (re)registering burns the OTHER twin's running
  executions — marked failed, job-status re-derived. Under liveness-driven
  pod restarts this cycles indefinitely.
- **Distortions.** Fan-out derivation collapses two physical seats into one
  logical seat (`alive[…]` keyed by name); attribution merges both
  histories into one person (forensics impossible); metric series share
  identical labels (conflicting Prometheus samples); the supervision
  channels scatter telemetry across two supervisors arbitrarily.

Disjoint clusters (separate databases) do not interfere functionally
(isolated universes); only aggregate observability blurs.

**Doctrine (half-stated).** Names must be globally DISTINCT and STABLE.
STABLE is covered by the F-30.4 NAME STABILITY landmark (pin `agent_name`
where hostnames churn); DISTINCT is the unstated clause. The hostname
default REDUCES accidental clashes but does not prevent them (cloned
images with static hostnames). Because credentials are FILES that can be
copied, two pods can legitimately hold IDENTICAL credentials for the same
name — the system cannot CRYPTOGRAPHICALLY distinguish twins, so the cure
is POLICY (enforcement + loud refusal), not stronger signing.

**Design (settled at landing).** Exclusivity is arbitrated by a SHARED
NAME LEASE in the Database service — the F-23 lease primitives
(`AcquireLease`/`ReleaseLease`/`GetLease`, the portable
update-then-insert CAS, namespaced `agent-name:<name>`), so the judgment
SPANS EVERY API POD (the pod-local contact clock that shipped first was
retired as the LEGACY posture for incarnations-less registrants). The
lease HOLDER is the agent's **INCARNATION** — a uuid minted ONCE and
persisted in a local file (default: beside the credential file,
`<credfile>.incarnation`; overridable via `incarnation_file` /
`CDROM_AGENT_INCARNATION_FILE`) — not the API pod (a twin could dodge it
by landing elsewhere) and not barely the name (a crash-restart would
fight its own ghost). With the
incarnation as holder:

- **Fast autorestart (the hard case):** a SIGKILLed agent's supervisor
  restarts it in ≪ the liveness window; the restart presents the SAME
  incarnation and re-acquires ITS OWN lease INSTANTLY (CAS holder-match)
  — no wait, no refusal. Persistence is what buys this: a per-boot
  identity would lose the lease war to a lucky rival.
- **True twin:** a different machine ⇒ a different incarnation ⇒ refused
  fleet-wide while the holder's renewals are fresh (`FailedPrecondition`
  naming the holder), wherever it lands.
- **Departure:** the holder stops renewing (death); the lease goes stale
  after `nameLeaseLivenessWindow = 3 × heartbeatInterval` (30 s — the
  same tune as before, now measured against the SHARED renewal clock) and
  any incarnation may take over. Clean deregistration RELEASES the lease
  (holder-checked), so the successor is admitted instantly.
- **Conservative bias unchanged:** a wrongly refused successor waits for
  its next retry (loud, self-healing); the data face is defended
  fleet-wide by the Slice 3 unique ACTIVE-coordinate index regardless.

**Surfaces threaded.** The incarnation rides the target-surface identity
verbs: `RegisterAgent` (acquire-or-refuse), `Heartbeat` (renew + detect
seizure — a beat that finds a FOREIGN holder reports `lease_displaced`
(pod-affinity-proof) and, sustained past one grace window, tears the
watch stream down so the agent re-registers to CONTEST the name),
`WatchJobs`-open / `ListPendingJobs` / `StartJobExecution` (admitted only
for the lease holder — a displaced agent draws no work for a contested
name), `DeregisterAgent` (release). Registrants with NO incarnation
(legacy posture) fall back to the pod-local contact-clock judgment.

**Secondary cosmetic (incarnation `generation` TAG on the Agent row): NOT
taken** — the incarnation NOW plays the substantive role (lease holder),
making the forensic tag redundant; the COMPLEMENT stands as analysed
(unique index = data face; this fix = control-plane face).

**Acceptance (MET — the ideas, realized, HA-hardened).** Twin A live;
twin B (same name/group, its own COPY of the credential file — the
realistic cloned-image case) attempts to register ⇒ B FAILS LOUDLY
(distinct `FailedPrecondition` naming the holder incarnation; B's boot
log carries the refusal and it keeps retrying), A undisturbed (a job to
the group launches UNDER A and succeeds). Kill A; B's retry ladder
acquires the stale lease ⇒ B succeeds and a second job succeeds under B.
CROSS-POD VARIANT: A on API pod 1, B on API pod 2 (same database) ⇒ B
REFUSED TOO (the lease arbitrates fleet-wide — the pod-local guard could
not see B). Fast-restart variant: same incarnation re-registers while its
own lease is still fresh ⇒ admitted INSTANTLY (unit-pinned). The
single-name e2e fleet stays green (e2e 27's successor re-registration
rides the same-incarnation reclaim — unaffected).

**LANDED (2026-11-28 pod-local; UPGRADED 2026-12-05 to the shared lease —
HA is a hard requirement).** Evidence:

- **LEASE GUARD** (`internal/api/grpc.go`): `assertNameOwnership` (the
  registration edge: `AcquireLease` for the registrant's incarnation;
  refusal evidenced via `GetLease`) + `renewNameLease` / `releaseNameLease`
  / `requireNameLease` (heartbeat / deregister / work-verb gates) +
  `noteSeizure` / `clearSeizure` (the symmetric seizure teardown, grace =
  one heartbeat, mirroring the credential-loss bound) +
  `nameLeaseLivenessWindow` / `nameLeaseTTLBudget` (30 s / 24 h).
  `assertNameContactClock` retains the LEGACY posture for incarnations-less
  registrants.
- **INCARNATION** (`internal/agent/incarnation.go`): `LoadOrCreateIncarnation`
  (read-or-mint, atomic write 0600, corrupted-content remint) +
  `DefaultIncarnationPath` (colocated with the credential file). Wired in
  `cmd/agent` (fatal at boot when unresolved — the agent cannot
  participate in name arbitration without a stable holder identity).
- **PROTOTYPES** (`proto/cdrom/api/v1/api.proto`, regenerated):
  `incarnation` on `RegisterAgentRequest` / `HeartbeatRequest` /
  `WatchJobsRequest` / `ListPendingJobsRequest` /
  `StartJobExecutionRequest` / `DeregisterAgentRequest`;
  `lease_displaced` on `HeartbeatResponse`.
- **UNIT DISCRIMINATORS** (`internal/api/namelease_test.go`, over a
  faithful lease-CAS simulator, all pass): first-registrar-wins + foreign
  refusal NAMING the holder; **fast-restart instant** (same incarnation,
  fresh lease ⇒ admitted; a rival is still refused meanwhile);
  stale-yields (skewed clock past the window ⇒ rival takeover);
  release-on-deregister (instant successor + forge-resistant holder-check);
  heartbeat renewal + seizure detection + sustained-seizure stream teardown;
  work-verb admission (holder yes / rival `PermissionDenied` / legacy
  posture yes); watch-open lease requirement. The LEGACY contact-clock
  discriminators (`namesteal_test.go`) remain green for the no-incarnation
  posture.
- **E2E 28 UPDATED** (`scripts/e2e/28-duplicate-agent-names.sh`): now
  incarnation-based (twin B's copied credential + its OWN minted
  incarnation ⇒ cross-machine realism); phases unchanged (refusal loud at
  boot; SIGKILL ⇒ takeover at T+32 s — the liveness window + retry slack).
  Green standalone (plaintext-leg run 2026-12-05) AND inside the full mTLS
  `make e2e` suite (2026-12-06, takeover at T+33 s).
- **E2E 29 ADDED** (`scripts/e2e/29-ha-name-leases.sh`, wired into
  `scripts/e2e.sh`): the CROSS-POD discriminator — a second API instance
  over the same database (gRPC :7121 / HTTP :8086 / metrics :9115); agent
  A on pod 1, twin B on pod 2 ⇒ B REFUSED (the pod-local guard would have
  admitted it — this is the HA proof); SIGKILL A ⇒ B's retry ladder takes
  over at T+33 s and the succession-era job succeeds. Green standalone
  (plaintext-leg run 2026-12-05) AND inside the full mTLS `make e2e` suite
  (2026-12-06 — the harness's cert-generation defect, root-caused and fixed
  that day, finally let the mTLS leg run; see the note below).
- **BATTERY.** `go build ./...`, `go vet ./...`, module-wide unit sweep,
  race suites over the changed packages (skipping the pre-existing racy
  `TestSourceRefreshLoopSyncsDueSource` fixture), and the mandated
  `GOOS=windows` / `GOOS=darwin` cross-compiles of `./cmd/...` all green.
- **NO BACKWARDS COMPAT** (project policy): the incarnation is MANDATORY
  for the agent binary (boot-fatal when unresolved); the no-incarnation
  fallback exists solely for the LEGACY wire posture (other callers of the
  gRPC verbs), not as a compat shim for old agents.

**Harness repair (2026-12-06).** The mTLS e2e leg's "IdP did not start
serving" failure — attributed to an environmental curl/OpenSSL 4.x
incompatibility on 2026-11-28 — was MISDIAGNOSED: the defect lived in the
HARNESS'S OWN CERTIFICATE GENERATION. `scripts/gencerts.sh` emitted a CA and
a leaf with IDENTICAL subjects (`C=US,O=cdrom,CN=cdrom`); strict OpenSSL
chain-building (curl 8.20 / s_client) rejects that symmetry (error 18,
"self-signed certificate" at depth 0) while Go's lenient x509 tolerates it —
hence the whole Go mesh worked and every curl probe of the IdP's HTTPS
surface died (the readiness wait timed out amid the RST storm). Minimal
differential proof: vary ONLY the CA subject ⇒ `openssl verify` flips from
error 18 to OK. Fix: differentiate the CA's subject (`CN=cdrom-ca`) +
explicit CA keyUsage (`digitalSignature,keyCertSign,cRLSign`); consumers
trust the `ca.crt` file, not its subject, so the change is invisible to the
mesh. Certified: `make e2e` (FULL SUITE, mutual TLS, all 29 scenarios)
green 2026-12-06.

## Checklist

- [x] Definitions separated into their own table (§1, LANDED 2026-11-14 — `job_definitions` + promotion migration + special-casing retired)
- [x] F-16 "phantom" diagnosed + start-time toll enforced (§2, 2026-11-11; residual release-path caveat noted therein)
- [x] Shell steps kill their process group on cancel/timeout (§3, LANDED 2026-11-14 — unix `Setpgid`+SIGKILL leg + Windows Job Object leg; discriminator tests + e2e 26 hardened)
- [x] Duplicate agent names refused while live — HA (§4, LANDED 2026-11-28 pod-local; UPGRADED 2026-12-05 to the SHARED NAME LEASE: Database-service arbitration spanning every API pod, incarnation = persistent lease holder (fast crash-restarts reclaim their own lease instantly; true twins refused fleet-wide), work verbs gated on lease ownership, seizure-driven re-registration, audited; unit discriminators + e2e 28 (single-pod) + e2e 29 (cross-pod); complemented by the Slice 3 unique index)
