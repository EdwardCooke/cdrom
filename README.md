# Cdrom

Cdrom — continuous delivery runtime, orchestrator and manager. A pipeline
tool: defines, schedules, and executes pipeline jobs across distributed
execution targets.

See [AGENT.md](AGENT.md) for the full architectural context.

## Repository Layout

```
cmd/
  api/        API/controller service entrypoint (HTTP for UI + gRPC for agents/agents/scheduler)
  db/         database service entrypoint
  scheduler/  scheduler service entrypoint
  artifacts/  artifacts service entrypoint
  agent/     long-lived agent entrypoint
  agent/      ephemeral Kubernetes agent entrypoint
internal/
  api/        API/controller layer: HTTP routing + gRPC control-plane server
  config/     shared configuration loading
  logging/    centralized logging (stdout or CDROM_LOG_FILE)
  services/
    data/     pipeline/job data service
    artifacts/ job artifact storage & retrieval
    scheduler/ job lifecycle + dispatch
    database/ storage backend abstraction (SQLite / PostgreSQL)
  agent/     long-lived agent implementation
  agent/      ephemeral worker implementation
ui/           React frontend
  tests/      UI tests
docs/         documentation
scripts/      build/release scripts
```

## Quick Start

```sh
make build   # build all binaries for the host platform into ./bin
make test    # run Go tests
make vet     # run go vet
```

## UI Development

The dev container includes Docker-in-Docker, Docker Compose, and Tilt; rebuild
the container after pulling changes to its configuration. The dev container
installs the latest Tilt release at build time (pin one by setting the
`TILT_VERSION` build arg). Outside the dev container, install Docker with
Docker Compose and [Tilt](https://tilt.dev/).
Run `tilt up` from the repository root and open http://localhost:3000. Tilt starts
the API, database, scheduler, artifacts, identity provider, source service,
and the Webpack development server. UI source changes are synced automatically.
The local database and artifacts persist in Docker volumes. This development
stack disables authentication and uses the default insecure secrets key; do
not expose it or use it for production. It provisions a dev execution agent
(credential issued once by `local/bootstrap/provision-agent.sh`) and seeds
example data on first boot (`local/bootstrap/seed-examples.sh`): the four
example environments (dev, staging, canary, production), two demo roles, an
`admin` user (`admin-password`, built-in admin role), a `demo` user
(`demo-password`) and a `demo-bot` service account with role bindings, and
the `example-deploy` pipeline — trigger a run from the UI to watch it flow
through the environments (production pauses at an approval gate).

The UI is a client-rendered React application using Primer React. Next.js is
not needed for the current authenticated, API-driven console: Webpack produces
static files with `npm ci --prefix ui && npm run build --prefix ui`. For
production, serve `ui/dist` from a static web server and route `/api` (including
WebSocket upgrades) to the Cdrom API on the same origin. The development
server provides that proxy automatically. Server rendering can be reconsidered
if public, search-indexed pages or server-side rendering become requirements.

## Binaries

| Binary | Purpose | Platforms |
|--------|---------|-----------|
| `api`    | API/controller serving the UI | host |
| `agent` | long-lived, group-targetable agent | Windows, Linux |
| `agent`  | ephemeral, one-off job execution in Kubernetes | Windows, Linux |
