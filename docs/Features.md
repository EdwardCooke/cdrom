# Cdrom — Feature Roadmap

This document catalogs the common features of a continuous delivery (CD)
platform that Cdrom should implement. It is written as an **implementation
roadmap**: each feature is self-contained, scoped to the concrete components in
this codebase, and given testable acceptance criteria so it can be picked up
and built in isolation.

> **How to use this doc.** This file is the **summary index**: it holds the
> baseline, the per-phase feature list, the suggested build order, and the
> implementation checklist. Each feature's full spec (what/why/scope/acceptance
> criteria/design decisions) lives in its own file under [`features/`](features/).
> When a feature is implemented, tick it in the checklist below and note any
> design decisions that should be folded back into `WORKER.md` /
> `Architecture.md`.

## Current state (what already exists)

Before adding features, note the baseline that is already built and working:

| Area | Status |
|------|--------|
| Pipeline model | `Pipeline` (name, description, job definitions with `key`/`needs`) — CRUD via DB service; a pipeline's jobs form a DAG (F-08) |
| Job model | `Job` (status, `target_group`, `key`, `depends_on`, start/finish timestamps) |
| Job lifecycle | `pending → running → succeeded / failed / cancelled / timed_out / skipped` |
| Dispatch | `target_group` set → fan out to live agents; empty → ephemeral K8s agent |
| DAG / dependencies | Jobs in a pipeline declare `needs` (other jobs' `key`s), forming a DAG (F-08); the graph is validated at save time (unique keys, known needs, no cycle), and a run's job instances are dispatched in parallel as their dependencies succeed (a failed dependency skips its dependents, F-06) |
| Execution targets | Long-lived **agents** (register, `WatchJobs` stream, heartbeat) and ephemeral **workers** (`GetJob` → run → report) |
| Job execution | **Real** — a job carries a `JobSpec` (ordered steps; each step's `type` selects a handler, defaulting to the built-in `shell` handler that reads its command/args/shell from the step's `params` and runs them with workdir, env, and a per-step timeout); the agent/worker run the steps in order via `internal/executor` and fail on the first step that errors. A job-level `timeout` bounds the whole job and a per-step `timeout` bounds a step; exceeding either terminates the job as `timed_out` (F-03), and a scheduler watchdog reaps jobs whose target goes silent |
| Retry & re-run | A job's `JobSpec` may carry a `retry` policy (`max_attempts` retries after the initial attempt, `backoff` delay); a scheduler retry loop re-dispatches a failed job up to the limit (a new attempt on the same `Job` row, `attempt` counter, F-04). A user can re-run any finished job (`POST /api/jobs/{id}/rerun`) for a fresh attempt; attempts are visible to the UI ("attempt N of M") |
| Cancellation | Cancelling a running job (`POST /api/jobs/{id}/cancel`) signals the execution target to stop the work (F-05): the API delivers a `JobCancellation` down the agent's `WatchJobs` stream (or an agent observes it on its next `GetJob`), the target interrupts the running step and reports `cancelled`; cancelling a finished job is a no-op |
| Job tokens | Minted per job by the API (via IdP), audience exchange, verified on status/artifact RPCs |
| UI auth | OIDC authorization-code + PKCE; the API verifies the OAuth token as a Bearer token (no session cookie) |
| Artifacts | General-purpose, namespaced file store (streamed upload/download); jobs scope files by job id, other callers (e.g. deployed releases) use their own namespaces; proxied through the API |
| Live events | WebSocket `/api/ws` — `job_status`, `agent`, and `job_log` events |
| Job logs | Streamed from the target to the API (`StreamJobLogs`), persisted to the artifacts service (one file per step + `job.log`), fanned out to the UI as `job_log` events, and retrievable via `GET /api/jobs/{id}/logs[/{name}]` |
| Transport | gRPC everywhere, optional mutual TLS |

The biggest remaining gap: a pipeline's definition is not yet versioned
(F-11). Runs (F-07), the job DAG (F-08), and automatic triggers — cron,
webhook, and event (F-09) — are in place; everything below builds toward
governing and automating them.

---

## Feature index

### Phase 1 — Core execution

Make a job actually do work, and make its execution observable and controllable.
These are the foundation every other feature depends on.

| ID | Feature | Status | Spec |
|----|---------|--------|------|
| F-01 | Job execution spec | done | [F-01](features/f-01-job-execution-spec.md) |
| F-02 | Job log streaming | done | [F-02](features/f-02-job-log-streaming.md) |
| F-03 | Job timeouts | done | [F-03](features/f-03-job-timeouts.md) |
| F-04 | Retry & re-run | done | [F-04](features/f-04-retry-rerun.md) |
| F-05 | Cancellation propagation | done | [F-05](features/f-05-cancellation-propagation.md) |
| F-06 | `skipped` job and step status | done | [F-06](features/f-06-skipped-status.md) |

### Phase 2 — Pipeline orchestration

Turn a flat list of jobs into a real, triggerable, parameterized pipeline.

| ID | Feature | Status | Spec |
|----|---------|--------|------|
| F-07 | Pipeline runs (first-class execution entity) | done | [F-07](features/f-07-pipeline-runs.md) |
| F-08 | Job dependencies (DAG) | done | [F-08](features/f-08-job-dependencies.md) |
| F-09 | Triggers | done | [F-09](features/f-09-triggers.md) |
| F-10 | Parameters & variables | done | [F-10](features/f-10-parameters-variables.md) |
| F-11 | Pipeline versioning | done | [F-11](features/f-11-pipeline-versioning.md) |

### Phase 3 — Safety & governance

Control who can do what, protect secrets, and keep an accountable record.

| ID | Feature | Status | Spec |
|----|---------|--------|------|
| F-12 | Secrets management | done | [F-12](features/f-12-secrets-management.md) |
| F-13 | Approval gates | done | [F-13](features/f-13-approval-gates.md) |
| F-13.1 | Parked gates (gates cost no residency: leading-edge gates synthesize at dispatch — no worker ever spawns until decided; mid-job gates EVAPORATE the worker after a grace window — the execution PARKS with its step outputs checkpointed, and approval spawns a resume worker that replays from the gate; the timeout clock freezes while parked) | done | [F-13.1](features/f-13.1-parked-gates.md) |
| F-14 | Roles & permissions (RBAC) | done | [F-14](features/f-14-rbac.md) |
| F-15 | Audit log | done | [F-15](features/f-15-audit-log.md) |
| F-16 | Concurrency control & queueing (per-group/global/per-key limits as regex-based rules in the database, editable at runtime via the API, pending queue, cross-pipeline templatable concurrency keys) | done | [F-16](features/f-16-concurrency-queueing.md) |
| F-17 | Environments & deployment targets (first-class environments that group targets and carry deployment policy: agent-declared environment membership (multiple, configurable), an approval gate (`requires_approval`, F-13), and an `automatic`/`manual` automation policy — a `manual` environment holds a run for an explicit proceed call and overrides any trigger and the previous environment; managed in the database via the API) | done | [F-17](features/f-17-environments.md) |

### Phase 4 — Delivery & observability

The higher-level CD capabilities that make the platform a complete delivery
tool.

| ID | Feature | Status | Spec |
|----|---------|--------|------|
| F-18 | Notifications | done | [F-18](features/f-18-notifications.md) |
| ~~F-19~~ | ~~Artifact promotion~~ — **absorbed into F-21.6** (publishing + promotion ride with artifact packages) | absorbed | [F-19](features/f-19-artifact-promotion.md) |
| F-20 | Observability & metrics | planned | [F-20](features/f-20-observability.md) |
| F-21 | Config as code (overview + file-format reference; decomposed into F-21.1…F-21.7) | planned | [F-21](features/f-21-config-as-code.md) |
| F-21.1 | File format & compiler (overview + file-format reference; decomposed into F-21.1.1…F-21.1.4) | planned | [F-21.1](features/f-21.1-file-format-compiler.md) |
| F-21.1.1 | Manifest envelope & compiler skeleton (`apiVersion`/`kind`/`metadata`/`spec`, `kind` dispatch, key-order parsing) | planned | [F-21.1.1](features/f-21.1.1-manifest-envelope.md) |
| F-21.1.2 | Step spec shape & name-based step referencing (handler-type key, `shell` string shorthand, `ref`, name-based step referencing) | planned | [F-21.1.2](features/f-21.1.2-step-spec.md) |
| F-21.1.3 | Variables, masked variables & secret sources (plain/`encrypted`/`secretSource`+`key`, `variableSets`, `secretSources`) | planned | [F-21.1.3](features/f-21.1.3-variables-secrets.md) |
| F-21.1.4 | Jobs, deployment options & import/export API (`spec.jobs` mapping + import/export round-trip) | planned | [F-21.1.4](features/f-21.1.4-jobs-import-export.md) |
| F-21.2 | Source-fetcher service (overview; decomposed into F-21.2.1…F-21.2.4) | planned | [F-21.2](features/f-21.2-source-fetcher.md) |
| F-21.2.1 | Service & gRPC contract (standalone `cmd/pipelinesource` gRPC server, `FetchSource` RPC + `SourceCredential`, protos, listen/metrics config) | planned | [F-21.2.1](features/f-21.2.1-service-contract.md) |
| F-21.2.2 | Reference format & parsing (the `<type>:<spec>` `git` / `http` / `file` reference, backslash escaping, left-to-right parser) | planned | [F-21.2.2](features/f-21.2.2-reference-format.md) |
| F-21.2.3 | Git repository cache (overview; decomposed into F-21.2.3.1…F-21.2.3.4) | planned | [F-21.2.3](features/f-21.2.3-git-repository-cache.md) |
| F-21.2.3.1 | Cache structure & index (on-disk cache root, portable per-repo directory naming, atomic text index file) | planned | [F-21.2.3.1](features/f-21.2.3.1-cache-structure-index.md) |
| F-21.2.3.2 | Fetch lifecycle (rolling-24h window, fetch-on-request, resync-on-failure) | planned | [F-21.2.3.2](features/f-21.2.3.2-fetch-lifecycle.md) |
| F-21.2.3.3 | Cross-replica locking (per-repo OS file lock with stale-lock timeout, shared cache across replicas) | planned | [F-21.2.3.3](features/f-21.2.3.3-cross-replica-locking.md) |
| F-21.2.3.4 | Cleanup thread (prune repositories inactive >24h, sweep orphaned directories, skip locked repos) | planned | [F-21.2.3.4](features/f-21.2.3.4-cleanup-thread.md) |
| F-21.2.4 | Fetch clients (overview; decomposed into F-21.2.4.1…F-21.2.4.3, one per fetcher) | planned | [F-21.2.4](features/f-21.2.4-fetch-clients.md) |
| F-21.2.4.1 | Git fetch client (read a file at a branch ref from the cache, `git-ssh`/`git-https` credential, commit-hash version) | planned | [F-21.2.4.1](features/f-21.2.4.1-git-fetch-client.md) |
| F-21.2.4.2 | HTTP fetch client (GET of the endpoint, headers from the `http` credential — optional, `ETag`/`Last-Modified` version) | planned | [F-21.2.4.2](features/f-21.2.4.2-http-fetch-client.md) |
| F-21.2.4.3 | File fetch client (read `<root><path>` rooted in `CDROM_PIPELINE_SOURCE_FILE_ROOT`, mtime version; disabled when no root) | planned | [F-21.2.4.3](features/f-21.2.4.3-file-fetch-client.md) |
| F-21.3 | Source credentials (DB-stored, prefix-matched, F-12-encrypted) — overview; decomposed into F-21.3.1…F-21.3.3 | planned | [F-21.3](features/f-21.3-source-credentials.md) |
| F-21.3.1 | SourceCredential model (a `name`, a `kind` of `git-ssh` / `git-https` / `http`, a `prefix`, a `description`, and the kind's secret material — F-12-encrypted when marked sensitive) + database storage | planned | [F-21.3.1](features/f-21.3.1-source-credential-model.md) |
| F-21.3.2 | Credential matching & use (explicit `credential` name, else longest matching `prefix`; the API decrypts the chosen credential for a single fetch and hands the plaintext to the fetcher) | planned | [F-21.3.2](features/f-21.3.2-credential-matching.md) |
| F-21.3.3 | Source-credential API (CRUD & redaction) (`GET/POST /api/source-credentials` + `GET/PUT/DELETE /api/source-credentials/{name}`, encrypt-on-write / redact-on-read, `source-credentials.can-view` / `can-manage`, `source_credential` WS event) | planned | [F-21.3.3](features/f-21.3.3-source-credential-api.md) |
| F-21.4 | Reusable units & cross-file imports (`importFrom` / `import` / `ref`) | done | [F-21.4](features/f-21.4-reusable-units-imports.md) |
| F-21.5 | Externally-sourced pipelines (overview + source-model reference; decomposed into F-21.5.1…F-21.5.3) | done | [F-21.5](features/f-21.5-externally-sourced-pipelines.md) |
| F-21.5.1 | Source model & storage (`PipelineSource`/`State`, `periodicRefresh` policy + admin override gate on `Pipeline`, stored YAML+hash, kickoff provenance fields on the run row, source CRUD, `GET …/source`) | done | [F-21.5.1](features/f-21.5.1-source-model-storage.md) |
| F-21.5.2 | The sync routine (fetch → hash → compare → recompile if changed; credential selection; serialization) | done | [F-21.5.2](features/f-21.5.2-sync-routine.md) |
| F-21.5.3 | Refresh triggers (periodic loop at the effective cadence — file `spec.periodicRefresh` (interval/cron) when the admin gate allows it, else the 2-min system default — refresh-on-run + kickoff provenance, manual refresh) | done | [F-21.5.3](features/f-21.5.3-refresh-triggers.md) |
| F-21.6 | Artifact packages (`spec.artifacts` resolution + per-run snapshot pin; `download_artifact`/`extract`/`publish_artifact` step handlers; job stage area under a configurable agent root; job-bound zip publishing via multiline globs; registry publish endpoint with explicit prerelease flag; promotes F-19's promotion op as a server-side blob copy) | done | [F-21.6](features/f-21.6-artifact-package-references.md) |
| F-21.7 | `tags` → `labels` rename (+ `metadata.annotations`) | done | [F-21.7](features/f-21.7-tags-to-labels-rename.md) |
| F-22 | Post-deploy verification & rollback (`branch` jobs observing dependency outcomes via `.deps.<key>.*`; `probe` health-check step; `rollback` step initiating a resumption run that carries over the cut point's strict-ancestor prefix and re-executes the rest from the anchor's verbatim snapshot; armed (job-mediated) and manual (operator) doors with depth≤1/no-re-arm and flap cooldown; `POST /api/pipelines/{id}/restart`) | done | [F-22](features/f-22-verification-rollback.md) |

### Phase 5 — High availability

Making the control plane survive pod churn and scale beyond a single API
instance. The full design (event log, hybrid push/pull dispatch, leader
election, cross-pod live logs, shared artifacts store) is in
[`HighAvailability.md`](HighAvailability.md).

| ID | Feature | Status | Spec |
|----|---------|--------|------|
| F-23 | High-availability control plane | done | [F-23](features/f-23-high-availability.md) |

### Phase 6 — Authentication

| ID | Feature | Status | Spec |
|----|---------|--------|------|
| F-24 | Username/password authentication | done | [F-24](features/f-24-username-password-auth.md) |
| F-25 | API keys | done | [F-25](features/f-25-api-keys.md) |
| F-26 | Service accounts | planned | [F-26](features/f-26-service-accounts.md) |
| F-27 | Approval groups (named approver sets) | done | [F-27](features/f-27-approval-groups.md) |
| F-28 | SCIM user provisioning (automatic user management from an external IdP; decomposed into F-28.1…F-28.5) | planned | [F-28](features/f-28-scim-provisioning.md) |

### Phase 7 — Organization & metadata

First-class labeling and organization of the platform's resources.

| ID | Feature | Status | Spec |
|----|---------|--------|------|
| F-29 | Labeling (key/value labels on pipelines, jobs, environments, agent groups, and agents; the `tags` term is renamed to `labels` as part of F-21; combined onto a job run when it is kicked off) | done | [F-29](features/f-29-tagging.md) |

### Phase 8 — Target credentials & execution topology

Durable, revocable identity for execution targets, and the role swap that
makes the ephemeral half portable (a future Kubernetes agent satisfies the
same contract by writing Pod env instead of forking a process).

| ID | Feature | Status | Spec |
|----|---------|--------|------|
| F-30 | Agent credentials & the agent/worker topology (tracked, renewable/rotatable/revocable IdP-issued JWTs for long-lived targets, distributed via the agent's credential file; agent↔API over TLS+bearer instead of mTLS; role swap — long-lived **agent** supervises ephemeral per-job **worker** subprocesses via an env-var mandate + loopback gRPC channel; parallel workers per agent; wholesale rename, no backwards compat; decomposed into F-30.1…F-30.4) | in progress | [F-30](features/f-30-agent-credentials-and-topology.md) |
| F-30.1 | Role swap & wholesale rename (behavior-preserving: long-lived target → agent, ephemeral one-job executable → worker, across binaries/packages/models/protos/config/RBAC/events/metrics/docs; registry reset on upgrade) | done | [F-30.1](features/f-30.1-role-swap-and-rename.md) |
| F-30.2 | Agent credential model & lifecycle (`AgentCredential` row, IdP-signed JWT with `jti`=row id, issue/list/renew-self/rotate/revoke endpoints, TTL + renew-ahead config, credential-file distribution, lapse semantics) | in progress (Slices 1–3 + `internal/credfile` primitive landed; the four consumption-side criteria MOVED to F-30.3) | [F-30.2](features/f-30.2-agent-credential-model.md) |
| F-30.3 | Target-surface auth & transport (mandatory bearer-credential on target RPCs, shared JWKS + row-liveness verifier, `RegisterAgent` name binding, stream teardown on revocation, mTLS stripped from the agent↔API leg) | done (Slices 1–3: shared verifier + liveness cache + throttled last_seen; mandatory presentation + name/attribute binding, agent credential-file boot/refusal, harness provisioning; streams + relaxed transport + live rotation adoption + auto-renew, e2e 24) | [F-30.3](features/f-30.3-target-surface-auth.md) |
| F-30.4 | Worker subprocess & supervision channel (env-only mandate, worker claims payload from API with job token, loopback `Signals`/`Telemetry` channel, `ReportChildDeath`, parallel children + per-coordinate uniqueness) | in progress (Slice 1 landed: supervised spawn + env-only mandate, identity-verb `StartJobExecution` + token-gated `GetJob` claim, attribution via token claim, exit-code roll-up, e2e 25; Slice 2 landed: loopback supervision channel — worker dials the agent, `ConnectJob`/`Signals`/`Telemetry` multiplexed on one connection, relayed cancellation with channel-carried ack (`cdrom_agent_cancel_signal_acks_total`), final-flush-before-exit, agent absorption of step/job/log samples into its exported series, total degradation, e2e 26; Slice 3 landed 2026-11-12: `ReportChildDeath` escalation (abrupt child death ⇒ prompt failure, F-05 immunity), graceful stop ordering (drain → interrupt → kill; `CDROM_SHUTDOWN_{,KILL_}GRACE`), the unique ACTIVE-coordinate index on `job_executions` (partial-filtered; rerun-history safe), the retirement of the register-time blind `AbandonAgentExecutions` (the agent is now the oracle of its own lineage), and Item B's k8s-restart story — the worker's mid-life reconnector (stable advertised address; sequenced samples make the rejoin idempotent), the agent's orphaned-observation adoption (boot-time `DiscoverAgentExecutions` sweep), and the routable resume-lane hardening (`VerifyJobToken` attestation), e2e 27) | [F-30.4](features/f-30.4-worker-supervision.md) |
| F-31 | Deferred refactors & known bugs (tracking sheet: §1 pipeline definitions in their own table — LANDED 2026-11-14: `job_definitions` (live-unique `(pipeline_id,key)`), NO legacy migration (decision: none installed), the poll/start special-casing retired, `GetJob` round-trips definition ids; §2 F-16 "phantom" premature slot release — ROOT CAUSED & FIXED 2026-11-11: the start itself now pays the concurrency toll atomically; §3 shell steps honour cancellation LAZILY — LANDED 2026-11-14: the step's process TREE dies on cancel/timeout (unix `Setpgid`+SIGKILL-over-negative-pgid; Windows Job Object w/ `KILL_ON_JOB_CLOSE`), daemonizers opt out by construction; §4 duplicate agent names — LANDED 2026-11-28, UPGRADED 2026-12-05 to the SHARED NAME LEASE (HA hard requirement): name exclusivity is arbitrated by a Database-service lease (F-23 primitives) spanning every API pod; the agent's persistent INCARNATION (uuid, beside its credential file) is the lease holder — fast crash-restarts reclaim their own lease instantly (CAS holder-match), true twins are refused fleet-wide (`FailedPrecondition` naming the holder), work verbs (poll/start/watch-open) are admitted only for the holder, seizures drive re-registration contests, clean deregistration releases the lease; audited, no backwards-compat bypass, e2e 28 (single-pod) + e2e 29 (cross-pod)) | done | [F-31](features/f-31-deferred-refactors.md) |

11. **F-14 → F-25 → F-26** — service accounts (non-human role-bound
    identities, two individually rotatable Database-generated keys,
    granular management permissions, disable/enable, and irreversible
    soft deletion with both key slots cleared). F-15 supplies audit history.


---

## Suggested build order

The phases are ordered so each builds on the last. A pragmatic first cut:

1. **F-18 → F-20 → F-21 → F-22** — notifications, observability,
   config-as-code (artifact publishing/promotion arrives inside F-21.6),
   verification/rollback.
1. **F-13 → F-14 → F-27** — approval groups (named approver sets an
    `approval` step references instead of individual users; membership
    resolved at decision time; role references, N-of-M quorum, claim-derived
    membership, and pipeline default approvers).
1. **F-24 → F-14 → F-28** — SCIM user provisioning (the corporate IdP
    provisions/deprovisions users and groups into the IdP's user directory;
    users are soft-deleted, never hard-deleted, so audit attribution survives
    deprovisioning; groups map to F-14 roles / F-27 approval groups);
    internally F-28.1 (metadata/config) → F-28.2 (caller auth) → F-28.3
    (soft-delete foundations) → F-28.4 (user management) → F-28.5 (group
    management).

---

## Implementation checklist

Tick each feature off as it lands.

- [x] F-01 Job execution spec
- [x] F-02 Job log streaming
- [x] F-03 Job timeouts
- [x] F-04 Retry & re-run
- [x] F-05 Cancellation propagation
- [x] F-06 `skipped` job status
- [x] F-07 Pipeline runs
- [x] F-08 Job dependencies (DAG)
- [x] F-09 Triggers (cron / webhook / event)
- [x] F-10 Parameters & variables
- [x] F-11 Pipeline versioning
- [x] F-12 Secrets management
- [x] F-13 Approval gates
- [x] F-14 Roles & permissions (RBAC)
- [x] F-15 Audit log
- [x] F-16 Concurrency control & queueing
- [x] F-17 Environments & deployment targets
- [x] F-18 Notifications
- [x] F-19 Artifact promotion (absorbed into F-21.6 — done there)
- [x] F-20 Observability & metrics
- [x] F-21 Config as code (overview; see F-21.1…F-21.7)
- [x] F-21.1 File format & compiler (overview; see F-21.1.1…F-21.1.4)
- [x] F-21.1.1 Manifest envelope & compiler skeleton
- [x] F-21.1.2 Step spec shape & name-based step referencing
- [x] F-21.1.3 Variables, masked variables & secret sources
- [x] F-21.1.4 Jobs, deployment options & import/export API
- [x] F-21.2 Source-fetcher service (overview; see F-21.2.1…F-21.2.4)
- [x] F-21.2.1 Service & gRPC contract
- [x] F-21.2.2 Reference format & parsing
- [x] F-21.2.3 Git repository cache (overview; see F-21.2.3.1…F-21.2.3.4)
- [x] F-21.2.3.1 Cache structure & index
- [x] F-21.2.3.2 Fetch lifecycle (fetch-on-request, resync)
- [x] F-21.2.3.3 Cross-replica locking
- [x] F-21.2.3.4 Cleanup thread
- [x] F-21.2.4 Fetch clients (overview; see F-21.2.4.1…F-21.2.4.3)
- [x] F-21.2.4.1 Git fetch client
- [x] F-21.2.4.2 HTTP fetch client
- [x] F-21.2.4.3 File fetch client
- [x] F-21.3 Source credentials (overview; see F-21.3.1…F-21.3.3)
- [x] F-21.3.1 SourceCredential model
- [x] F-21.3.2 Credential matching & use (selection + decrypt/hand-off + sync-failure surfacing via the minimal F-21.5.1/F-21.5.2 slice)
- [x] F-21.3.3 Source-credential API (CRUD & redaction + the delete-rejection guard via the minimal F-21.5.1 slice)
- [x] F-21.4 Reusable units & cross-file imports
- [x] F-21.5 Externally-sourced pipelines (overview; see F-21.5.1…F-21.5.3)
- [x] F-21.5.1 Source model & storage
- [x] F-21.5.2 The sync routine
- [x] F-21.5.3 Refresh triggers
- [x] F-21.6 Artifact packages (references + consumption handlers)
- [x] F-21.7 `tags` → `labels` rename
- [x] F-22 Post-deploy verification & rollback
- [x] F-23 High-availability control plane
- [x] F-24 Username/password authentication
- [x] F-25 API keys
- [x] F-26 Service accounts
- [x] F-27 Approval groups (named approver sets)
- [ ] F-28 SCIM user provisioning (overview; see F-28.1…F-28.5)
- [x] F-28.1 SCIM metadata & service configuration
- [x] F-28.2 SCIM caller authentication _(all 3 slices landed: store + pool
      semantics + IdP derivation + permissions; admin API + audit + prune
      sweep; the IdP guard enforcing the pool on every /scim/v2 route with
      failure recording)_
- [x] F-28.3 User lifecycle foundations (soft delete)
- [ ] F-28.4 SCIM user management _(S1 identity anchors landed: unique
      `username` keying, optional `email`, mutually-exclusive locators,
      subject-claim=username token minting; S2 `/Users` resource landed:
      provision/re-provision/got-married conflict matrix, definite-replace
      PUT, filter subset + `count` pagination, connector-attributed audit,
      `cdrom_scim_operations_total`; list filtering PUSHED DOWN into the
      database via a generic equality algebra — the listing service accepts
      canonical-attribute predicates (case sensitivity pinned per predicate,
      booleans literal, unknown attributes InvalidArgument), also exposed on
      the IdP gRPC `ListUsers.generic_filter` for future admin user-search;
      S3 consolidated admission gate landed: the IdP's `AdmitPrincipal`
      adjudicates every HUMAN principal PER REQUEST (no cache — a SCIM
      deactivation bites the next hop) from the API's auth middleware via
      the `Auth.SetAdmissionPolicy` seam; origin-independent judgment
      (foreign-issuer tokens included); SCIM-enabled ⇒ unknown denied,
      SCIM-disabled ⇒ JIT auto-provision (claim roles required at birth,
      monotonic role growth + name/email refresh on return visits,
      write-only-if-moving); distinct 403 texts per verdict, IdP-down ⇒
      503 fail-closed; machine principals (service accounts, job tokens)
      exempt; `cdrom_admissions_total{verdict}`; trust-the-issuer subject
      handling (no charset bounds — Azure UPNs/'emails-as-usernames');
      dev-shim `?roles=` corporate-issuer simulation powering the e2e gate
      legs; S4 operator switches + restricted writes + system info landed:
      `idp.local_login_enabled` (default on; false = SSO-ONLY — the IdP
      refuses standing logins and registration, admitting only temporal
      break-glass logins; a calm mode switch, no boot alarm), `LoginResponse.
      channel` (`standing`|`temporal`), the `PUT /api/users/{id}` restricted-
      write lock (any identity-field touch on a SCIM-managed user ⇒ 409,
      detected by PRESENCE so value-preserving no-ops trip it; roles-only and
      DELETE pass; JIT/local users fully editable; the row's provenance is
      fetched BY ID from the Database service — one row, never a whole-table
      list), and the unauthenticated
      `GET /api/system/info` aggregator (API-local flags + IdP `DescribeSystem`
      + Artifacts `Describe`; a degraded/unwired component ⇒ `null` segment,
      endpoint still 200; strictly non-secret; S5 e2e + docs fold-back landed:
      `22-scim-users.sh` now covers the full lifecycle + gate modes + the
      local-login switch (SSO-only IdP refuses standing login/register, admits
      break-glass temporal, system-info contrast), and the WHOLE e2e suite
      runs under MUTUAL TLS (throwaway CA per run, `CDROM_TLS_*` +
      `CURL_CA_BUNDLE` exported — the IdP's OIDC surface serves HTTPS and the
      break-glass drill demonstrates affirmative coinage); UI consumption of
      `/api/system/info` DEFERRED (frontend not yet scaffolded — ruled
      2026-11-06; the contract it would consume is landed and e2e-proofed)_
- [x] F-28.5 SCIM group management _(LANDED 2026-11-07, five slices:
      storage/RPCs with DB-side filtering + `RoleBinding.Origin`, SCIM
      `/Groups` resource (group `externalId` create-only/immutable/filterable),
      mapping applicator — `scim_group`-laned role bindings, `role_change`
      invalidation (no-restart enforcement), embedded-`groups` switchover,
      deprovisioning neutrality, `ag:` approval-group mirror (stretch),
      read-only `/api/groups` admin surface (pre-UI), e2e 23. Rulings:
      verbatim opaque member values (unknown users ignored + logged),
      `displayName` NOT unique, missing mapped roles warned not created,
      operators keep manual role grants on SCIM-managed users)_
- [x] F-29 Labeling (key/value labels on pipelines, jobs, environments, agent groups, and agents; combined onto a job run)
