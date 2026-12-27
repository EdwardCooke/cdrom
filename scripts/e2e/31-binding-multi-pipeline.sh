#!/usr/bin/env bash
#
# 31-binding-multi-pipeline.sh — F-14: a role scoped to MULTIPLE pipelines.
#
# Scope lives on the ROLE, not the binding: a role's pipeline scope is a
# SET, and every principal bound to the role shares it. This scenario
# creates a custom role scoped to TWO pipelines, binds it to a role-less
# user, and proves the grant covers both (run triggers return 201) but not
# a third pipeline (403). It then narrows the ROLE with PUT to a single
# pipeline (the second pipeline drops to 403), confirms the binding create
# is idempotent, and removes the binding with DELETE.
#
# Roles/bindings are written through the OPEN main API (:8080, synthetic
# admin, no delegation dance); permission checks run through the
# RBAC-enabled API (:8081) as the bound user.
#
# Usage: scripts/e2e/31-binding-multi-pipeline.sh
#
# Requires: the built binaries in ./bin (run `make build` first), curl, and
# jq. The script always tears the stack down and removes its temp directory
# on exit, even on failure.

set -euo pipefail
source "$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)/lib.sh"

e2e_boot_stack with-agent

log ">> verifying multi-pipeline role bindings (F-14)"

e2e_ensure_users http://127.0.0.1:8080

e2e_start_rbac_api
RBAC=http://127.0.0.1:8081
MAIN=http://127.0.0.1:8080

ADMIN_TOKEN=$(e2e_login "$RBAC" "$E2E_USER_ADA_USERNAME" "$E2E_USER_ADA_PASSWORD")

# Two pipelines to scope the binding to, plus a third it must NOT cover.
e2e_authed_request POST "$RBAC/api/pipelines" "$ADMIN_TOKEN" '{"name":"binding-scope-alpha"}'
[ "$HTTP_CODE" = "201" ] || { echo ">> create alpha pipeline returned $HTTP_CODE, want 201 ($HTTP_BODY)" >&2; exit 1; }
P_ALPHA=$(printf '%s' "$HTTP_BODY" | jq -r '.id')

e2e_authed_request POST "$RBAC/api/pipelines" "$ADMIN_TOKEN" '{"name":"binding-scope-beta"}'
[ "$HTTP_CODE" = "201" ] || { echo ">> create beta pipeline returned $HTTP_CODE, want 201 ($HTTP_BODY)" >&2; exit 1; }
P_BETA=$(printf '%s' "$HTTP_BODY" | jq -r '.id')

e2e_authed_request POST "$RBAC/api/pipelines" "$ADMIN_TOKEN" '{"name":"binding-scope-gamma"}'
[ "$HTTP_CODE" = "201" ] || { echo ">> create gamma pipeline returned $HTTP_CODE, want 201 ($HTTP_BODY)" >&2; exit 1; }
P_GAMMA=$(printf '%s' "$HTTP_BODY" | jq -r '.id')

# A custom role scoped to BOTH alpha and beta (beta first, with a duplicate
# — the stored scope normalises to the sorted set [alpha, beta]).
e2e_http_request POST "$MAIN/api/roles" \
  "{\"name\":\"multi-scope\",\"description\":\"e2e multi-pipeline role\",\"permissions\":[\"pipelines.can-view\",\"runs.can-trigger\"],\"pipeline_ids\":[$P_BETA,$P_ALPHA,$P_BETA]}"
[ "$HTTP_CODE" = "201" ] || { echo ">> create multi-scope role returned $HTTP_CODE, want 201 ($HTTP_BODY)" >&2; exit 1; }
printf '%s' "$HTTP_BODY" | jq -e --argjson a "$P_ALPHA" --argjson b "$P_BETA" \
  '.pipeline_ids == [$a, $b]' >/dev/null \
  || { echo ">> role pipeline_ids not normalised to [$P_ALPHA $P_BETA]: $HTTP_BODY" >&2; exit 1; }

# A user with NO roles: only the binding below grants them anything.
e2e_authed_request POST "$RBAC/api/users" "$ADMIN_TOKEN" \
  '{"first_name":"Multi","last_name":"Pipe","username":"multi","password":"pw","roles":[]}'
[ "$HTTP_CODE" = "201" ] || { echo ">> create multi user returned $HTTP_CODE, want 201 ($HTTP_BODY)" >&2; exit 1; }
MULTI_ID=$(printf '%s' "$HTTP_BODY" | jq -r '.id')
[ -n "$MULTI_ID" ] && [ "$MULTI_ID" != "null" ] \
  || { echo ">> could not parse multi user id: $HTTP_BODY" >&2; exit 1; }

# Bind the scoped role to multi (the binding itself carries no scope).
e2e_http_request POST "$MAIN/api/role-bindings" \
  "{\"principal_kind\":\"user\",\"principal_id\":\"$MULTI_ID\",\"role_name\":\"multi-scope\"}"
[ "$HTTP_CODE" = "201" ] || { echo ">> create binding returned $HTTP_CODE, want 201 ($HTTP_BODY)" >&2; exit 1; }
BINDING_ID=$(printf '%s' "$HTTP_BODY" | jq -r '.id')
[ -n "$BINDING_ID" ] && [ "$BINDING_ID" != "null" ] \
  || { echo ">> could not parse binding id: $HTTP_BODY" >&2; exit 1; }

# Idempotent: posting the same binding again returns the SAME binding.
e2e_http_request POST "$MAIN/api/role-bindings" \
  "{\"principal_kind\":\"user\",\"principal_id\":\"$MULTI_ID\",\"role_name\":\"multi-scope\"}"
[ "$HTTP_CODE" = "201" ] || { echo ">> re-create binding returned $HTTP_CODE, want 201 ($HTTP_BODY)" >&2; exit 1; }
[ "$(printf '%s' "$HTTP_BODY" | jq -r '.id')" = "$BINDING_ID" ] \
  || { echo ">> re-created binding id differs: $HTTP_BODY (want $BINDING_ID)" >&2; exit 1; }

# The grant covers alpha and beta, but not gamma.
MULTI_TOKEN=$(e2e_login "$RBAC" "multi" "pw")
e2e_authed_request POST "$RBAC/api/pipelines/$P_ALPHA/runs" "$MULTI_TOKEN" '{"release_name":"multi-alpha"}'
[ "$HTTP_CODE" = "201" ] || { echo ">> multi trigger alpha returned $HTTP_CODE, want 201 ($HTTP_BODY)" >&2; exit 1; }
e2e_authed_request POST "$RBAC/api/pipelines/$P_BETA/runs" "$MULTI_TOKEN" '{"release_name":"multi-beta"}'
[ "$HTTP_CODE" = "201" ] || { echo ">> multi trigger beta returned $HTTP_CODE, want 201 ($HTTP_BODY)" >&2; exit 1; }
e2e_authed_request POST "$RBAC/api/pipelines/$P_GAMMA/runs" "$MULTI_TOKEN" '{"release_name":"multi-gamma"}'
[ "$HTTP_CODE" = "403" ] || { echo ">> multi trigger gamma returned $HTTP_CODE, want 403 ($HTTP_BODY)" >&2; exit 1; }

# Narrow the ROLE to alpha only: beta drops out of the grant (the binding
# is untouched — scope lives on the role).
e2e_http_request PUT "$MAIN/api/roles/multi-scope" \
  "{\"name\":\"multi-scope\",\"pipeline_ids\":[$P_ALPHA],\"pipeline_ids_set\":true}"
[ "$HTTP_CODE" = "200" ] || { echo ">> narrow role returned $HTTP_CODE, want 200 ($HTTP_BODY)" >&2; exit 1; }
printf '%s' "$HTTP_BODY" | jq -e --argjson a "$P_ALPHA" '.pipeline_ids == [$a]' >/dev/null \
  || { echo ">> narrowed role pipeline_ids not [$P_ALPHA]: $HTTP_BODY" >&2; exit 1; }

MULTI_TOKEN=$(e2e_login "$RBAC" "multi" "pw")
e2e_authed_request POST "$RBAC/api/pipelines/$P_ALPHA/runs" "$MULTI_TOKEN" '{"release_name":"multi-alpha-after-narrow"}'
[ "$HTTP_CODE" = "201" ] || { echo ">> multi trigger alpha after narrow returned $HTTP_CODE, want 201 ($HTTP_BODY)" >&2; exit 1; }
e2e_authed_request POST "$RBAC/api/pipelines/$P_BETA/runs" "$MULTI_TOKEN" '{"release_name":"multi-beta-after-narrow"}'
[ "$HTTP_CODE" = "403" ] || { echo ">> multi trigger beta after narrow returned $HTTP_CODE, want 403 ($HTTP_BODY)" >&2; exit 1; }

# Remove the binding: the user is back to deny-by-default.
e2e_http_request DELETE "$MAIN/api/role-bindings/$BINDING_ID"
[ "$HTTP_CODE" = "200" ] || { echo ">> delete binding returned $HTTP_CODE, want 200 ($HTTP_BODY)" >&2; exit 1; }
e2e_http_request GET "$MAIN/api/role-bindings?principal_id=$MULTI_ID"
[ "$HTTP_CODE" = "200" ] || { echo ">> list bindings returned $HTTP_CODE, want 200 ($HTTP_BODY)" >&2; exit 1; }
[ "$(printf '%s' "$HTTP_BODY" | jq 'length')" = "0" ] \
  || { echo ">> bindings after delete = $HTTP_BODY, want none" >&2; exit 1; }

log ">> 31-binding-multi-pipeline PASSED"
