#!/usr/bin/env bash
#
# seed-examples.sh — DEV-STACK ONLY (Tilt/local compose): provisions the
# example data on first boot so the UI is interesting immediately:
#
#   1. Environments (F-17): dev, staging, canary (automatic) and
#      production (manual — a run waits for an explicit proceed call).
#   2. Roles (F-14): demo-viewer (read-only) and demo-operator (extends
#      demo-viewer via `includes`, plus trigger/cancel/approve/reject).
#   3. An admin user (admin / admin-password) with the built-in admin role,
#      elevated to demo-operator too (via PUT) so the delegation rule lets
#      it grant that role to others.
#   4. A demo user (demo / demo-password) with the demo-operator role
#      (stored directly on the user, not via a binding).
#   5. A demo-bot service account (F-26) with a demo-operator binding.
#   6. The example-deploy pipeline (examples/example-deploy.yaml) — four
#      jobs across the four environments above.
#
# IDEMPOTENT: every step tolerates "already exists" (environments upsert,
# roles/users/service accounts return 409, bindings are idempotent
# server-side, the pipeline create returns 409), so the service can re-run
# on every `tilt up` / `docker compose up` without churning state.
#
# The dev API runs with auth ON: the seed registers the first user
# (admin / admin-password — the IdP gives the first registrant the admin
# role), signs in, and threads the bearer through every call below.
# The Tilt image is debian-slim WITHOUT curl/wget/jq, so HTTP is raw over
# bash's /dev/tcp (same technique as provision-agent.sh) and JSON fields are
# pulled with sed. Fine for the dev stack (plaintext, single-line JSON);
# do NOT crib this for anything hardened.
set -euo pipefail

API_HOST="${CDROM_DEV_API_HOST:-api}"
API_PORT="${CDROM_DEV_API_PORT:-8080}"
EXAMPLE_PIPELINE="${CDROM_EXAMPLE_PIPELINE:-/examples/example-deploy.yaml}"

# --- HTTP plumbing ----------------------------------------------------------

# BEARER (global, set by the bootstrap below) is sent as Authorization on
# every request once the seed has signed in.
BEARER=""

# http_req METHOD PATH [BODY] — raw HTTP/1.1 over /dev/tcp in a subshell
# (fds stay local). Prints "<status>\n<body>"; the body is assumed
# single-line JSON (writeJSON's compact form).
http_req() {
  local method="$1" path="$2" body="${3:-}"
  (
    exec 3<>"/dev/tcp/${API_HOST}/${API_PORT}" || exit 1
    # Emit the Authorization header only when signed in. (Building it via
    # $(...) would eat the trailing CRLF and glue it to the next header.)
    if [ -n "$BEARER" ]; then
      if [ -n "$body" ]; then
        printf '%s %s HTTP/1.1\r\nHost: %s\r\nAuthorization: Bearer %s\r\nContent-Type: application/json\r\nContent-Length: %d\r\nConnection: close\r\n\r\n%s' \
          "$method" "$path" "$API_HOST" "$BEARER" "${#body}" "$body" >&3
      else
        printf '%s %s HTTP/1.1\r\nHost: %s\r\nAuthorization: Bearer %s\r\nConnection: close\r\n\r\n' \
          "$method" "$path" "$API_HOST" "$BEARER" >&3
      fi
    elif [ -n "$body" ]; then
      printf '%s %s HTTP/1.1\r\nHost: %s\r\nContent-Type: application/json\r\nContent-Length: %d\r\nConnection: close\r\n\r\n%s' \
        "$method" "$path" "$API_HOST" "${#body}" "$body" >&3
    else
      printf '%s %s HTTP/1.1\r\nHost: %s\r\nConnection: close\r\n\r\n' \
        "$method" "$path" "$API_HOST" >&3
    fi
    local line='' status='' resp=''
    while IFS= read -r line <&3; do
      line="${line%$'\r'}"
      if [ -z "$status" ]; then
        status="${line#HTTP/1.1 }"
        status="${status%% *}"
      elif [ -z "$line" ]; then
        : # blank line: headers ended; body follows
      else
        resp+="$line"
      fi
    done
    printf '%s\n%s' "$status" "$resp"
  )
}

# call METHOD PATH [BODY] — sets HTTP_STATUS and HTTP_BODY.
call() {
  local out
  out="$(http_req "$@")" || { HTTP_STATUS="000"; HTTP_BODY=""; return 0; }
  HTTP_STATUS="${out%%$'\n'*}"
  HTTP_BODY="${out#*$'\n'}"
}

# expect DESC STATUSES — assert HTTP_STATUS is one of the space-separated
# codes (e.g. "201 409"); fail loudly otherwise.
expect() {
  case " $2 " in
    *" $HTTP_STATUS "*) ;;
    *) echo "seed: $1: HTTP ${HTTP_STATUS:-unknown} (want $2): $HTTP_BODY" >&2; return 1 ;;
  esac
}

# json_str FIELD — first "FIELD":"value" in $HTTP_BODY.
json_str() {
  printf '%s' "$HTTP_BODY" | sed -n "s/.*\"$1\":\"\\([^\"]*\\)\".*/\\1/p" | head -1
}

# json_num FIELD — first "FIELD":<number> in $HTTP_BODY.
json_num() {
  printf '%s' "$HTTP_BODY" | sed -n "s/.*\"$1\":\\([0-9]*\\).*/\\1/p" | head -1
}

# wait_for_api — poll until the API answers a real request (TCP alone is not
# enough: the router only listens once main reaches Serve, and the IdP must
# be healthy before the API boots).
wait_for_api() {
  local i
  for i in $(seq 1 60); do
    # /api/system/info is auth-exempt, so it answers 200 even before the
    # bootstrap login (every other route 401s until the bearer is set).
    call GET /api/system/info
    if [ "$HTTP_STATUS" = "200" ]; then
      return 0
    fi
    sleep 1
  done
  echo "seed: API ${API_HOST}:${API_PORT} never answered" >&2
  return 1
}

# login_admin — sign in as admin and (re)set BEARER. Called at bootstrap
# and AGAIN after admin's roles change: the token stamps the roles at
# mint time, so a pre-elevation token still says "admin" only.
login_admin() {
  call POST /api/login '{"username":"admin","password":"admin-password"}'
  expect "login admin" "200"
  BEARER="$(json_str access_token)"
  [ -n "$BEARER" ] || { echo "seed: login returned no access_token" >&2; exit 1; }
}

# --- seed --------------------------------------------------------------------

echo "seed: waiting for the API..."
wait_for_api

# Bootstrap admin: the first user ever registered gets the admin role
# (IdP defaultRoles), so registering admin first makes it the superuser;
# later runs hit 409 and the login below still works. Then sign in and
# thread the bearer through every call that follows.
echo "seed: bootstrap admin..."
call POST /api/register '{"username":"admin","first_name":"Admin","last_name":"User","email":"admin@example.com","password":"admin-password"}'
case "$HTTP_STATUS" in
  201) ;;
  409) ;;
  *) echo "seed: register admin: HTTP ${HTTP_STATUS:-unknown}: $HTTP_BODY" >&2; exit 1 ;;
esac
login_admin

echo "seed: environments..."
call POST /api/environments '{"name":"dev","description":"Development environment (example data)","automation":"automatic"}'
expect "environment dev" "201"
call POST /api/environments '{"name":"staging","description":"Staging environment (example data)","automation":"automatic"}'
expect "environment staging" "201"
call POST /api/environments '{"name":"canary","description":"Canary environment (example data)","automation":"automatic"}'
expect "environment canary" "201"
call POST /api/environments '{"name":"production","description":"Production environment (example data): manual — runs wait for an explicit proceed call","automation":"manual"}'
expect "environment production" "201"

echo "seed: roles..."
call POST /api/roles '{"name":"demo-viewer","description":"Example read-only role: view pipelines, agents, and environments.","permissions":["pipelines.can-view","agents.can-view","environments.can-view"]}'
expect "role demo-viewer" "201 409"
call POST /api/roles '{"name":"demo-operator","description":"Example operator role: demo-viewer plus trigger/cancel runs and approve/reject gates.","permissions":["runs.can-trigger","runs.can-cancel","jobs.can-approve","jobs.can-reject"],"includes":["demo-viewer"]}'
expect "role demo-operator" "201 409"

# Admin already exists (registered + signed in during the bootstrap above).
echo "seed: demo user..."
# createUser stores roles directly (no delegation check), so demo can be
# born with demo-operator outright. On a re-run (409) the PUT below
# repairs any older demo-viewer-only row.
call POST /api/users '{"username":"demo","first_name":"Demo","last_name":"User","email":"demo@example.com","password":"demo-password","roles":["demo-operator"]}'
expect "user demo" "201 409"
# Resolve demo's numeric id (bindings key on it, not the username).
if [ "$HTTP_STATUS" = "201" ]; then
  DEMO_ID="$(json_str id)"
else
  call GET /api/users
  expect "list users" "200"
  DEMO_ID="$(printf '%s' "$HTTP_BODY" | sed -n 's/.*"id":"\([0-9]*\)"[^}]*"username":"demo".*/\1/p' | head -1)"
fi
[ -n "$DEMO_ID" ] || { echo "seed: could not resolve demo's id" >&2; exit 1; }
call PUT "/api/users/$DEMO_ID" '{"roles":["demo-operator"]}'
expect "elevate demo to demo-operator" "200"

# Elevate admin to demo-operator too: the delegation rule (CanGrant) only
# lets a caller bind a role it already holds, so without this the
# demo-bot binding below would 403. Resolving admin's id needs the listing
# (register's response is discarded by the bootstrap's case check).
call GET /api/users
expect "list users (admin)" "200"
ADMIN_ID="$(printf '%s' "$HTTP_BODY" | sed -n 's/.*"id":"\([0-9]*\)"[^}]*"username":"admin".*/\1/p' | head -1)"
[ -n "$ADMIN_ID" ] || { echo "seed: could not resolve admin's id" >&2; exit 1; }
call PUT "/api/users/$ADMIN_ID" '{"roles":["admin","demo-operator"]}'
expect "elevate admin to demo-operator" "200"
# Fresh token carrying demo-operator, so the binding below passes CanGrant.
login_admin

echo "seed: demo-bot service account..."
call POST /api/service-accounts '{"login_name":"demo-bot","display_name":"Demo Bot","description":"Example service account (example data)."}'
if [ "$HTTP_STATUS" = "201" ]; then
  SA_ID="$(json_str id)"
elif [ "$HTTP_STATUS" = "409" ]; then
  # Already exists: find its id from the listing (id precedes login_name in
  # each account object).
  call GET /api/service-accounts
  expect "list service accounts" "200"
  SA_ID="$(printf '%s' "$HTTP_BODY" | sed -n 's/.*"id":"\([0-9]*\)"[^}]*"login_name":"demo-bot".*/\1/p' | head -1)"
else
  echo "seed: service account demo-bot: HTTP ${HTTP_STATUS:-unknown}: $HTTP_BODY" >&2
  exit 1
fi
[ -n "$SA_ID" ] || { echo "seed: could not resolve demo-bot's id" >&2; exit 1; }

echo "seed: role bindings..."
# Demo carries demo-operator directly on its user row (above); only the
# service account needs a binding.
call POST /api/role-bindings "{\"principal_kind\":\"service-account\",\"principal_id\":\"$SA_ID\",\"role_name\":\"demo-operator\"}"
expect "binding demo-bot -> demo-operator" "201 200"

echo "seed: example pipeline..."
if [ ! -s "$EXAMPLE_PIPELINE" ]; then
  echo "seed: example pipeline file missing: $EXAMPLE_PIPELINE" >&2
  exit 1
fi
call POST /api/pipelines "$(cat "$EXAMPLE_PIPELINE")"
expect "pipeline example-deploy" "201 409"
PIPELINE_ID="$(json_num id)"

echo "seed: done."
echo "  admin user:      admin / admin-password (roles: admin + demo-operator)"
echo "  user:            demo / demo-password (role: demo-operator)"
echo "  service account: demo-bot (id $SA_ID, binding demo-operator)"
echo "  environments:    dev, staging, canary, production (manual)"
echo "  pipeline:        example-deploy${PIPELINE_ID:+ (id $PIPELINE_ID)} — trigger a run from the UI"
