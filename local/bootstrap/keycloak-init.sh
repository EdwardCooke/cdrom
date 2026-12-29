#!/usr/bin/env bash
#
# keycloak-init.sh — DEV-STACK ONLY (Tilt/local compose): pushes the
# Keycloak realm's users + groups into Cdrom's SCIM surface so the OIDC
# login path (SCIM mode: no JIT) has a directory to admit against.
#
#   1. Waits for Keycloak (master token) and the IdP's SCIM surface.
#   2. Creates ONE SCIM key via the API (admin login) and saves it to the
#      keycloak-data volume — re-runs reuse it, so the key is never churned.
#   3. Reads alice/bob/carol + the Operators/Viewers groups from Keycloak
#      and POSTs them to /scim/v2/Users and /scim/v2/Groups (idempotent:
#      existing users/groups are re-PUT with the same values).
#
# Member values are the Keycloak user UUIDs (the same value pushed as
# externalId), so the SCIM group applicator resolves membership and derives
# the mapped roles (Operators -> operator, Viewers -> viewer).
#
# The Tilt image is debian-slim WITHOUT curl/wget/jq, so HTTP is raw over
# bash's /dev/tcp (same technique as seed-examples.sh) and JSON fields are
# pulled with sed. Fine for the dev stack (plaintext, single-line JSON);
# do NOT crib this for anything hardened.
set -euo pipefail

KC_HOST="${CDROM_DEV_KC_HOST:-localhost}"
KC_PORT="${CDROM_DEV_KC_PORT:-8180}"
REALM="${CDROM_DEV_KC_REALM:-cdrom}"
API_HOST="${CDROM_DEV_API_HOST:-api}"
API_PORT="${CDROM_DEV_API_PORT:-8080}"
IDP_HOST="${CDROM_DEV_IDP_HOST:-idp}"
IDP_PORT="${CDROM_DEV_IDP_PORT:-7104}"
SCIM_KEY_FILE="${CDROM_SCIM_KEY_FILE:-/data/scim-key}"
MASTER_SECRET="${KC_ADMIN_PASSWORD:-admin-password}"

# --- HTTP plumbing ----------------------------------------------------------
# req HOST PORT METHOD PATH [BODY] — prints "<status>\n<body>". Header/body
# assembly branches on emptiness (building an Authorization header via $(...)
# would eat the trailing CRLF and glue it to the next header).
req() {
  local host="$1" port="$2" method="$3" path="$4" body="${5:-}" auth="${6:-}"
  (
    exec 3<>"/dev/tcp/${host}/${port}" || exit 1
    if [ -n "$auth" ]; then
      if [ -n "$body" ]; then
        printf '%s %s HTTP/1.1\r\nHost: %s\r\nAuthorization: Bearer %s\r\nContent-Type: application/json\r\nContent-Length: %d\r\nConnection: close\r\n\r\n%s' \
          "$method" "$path" "$host" "$auth" "${#body}" "$body" >&3
      else
        printf '%s %s HTTP/1.1\r\nHost: %s\r\nAuthorization: Bearer %s\r\nConnection: close\r\n\r\n' \
          "$method" "$path" "$host" "$auth" >&3
      fi
    elif [ -n "$body" ]; then
      printf '%s %s HTTP/1.1\r\nHost: %s\r\nContent-Type: application/json\r\nContent-Length: %d\r\nConnection: close\r\n\r\n%s' \
        "$method" "$path" "$host" "${#body}" "$body" >&3
    else
      printf '%s %s HTTP/1.1\r\nHost: %s\r\nConnection: close\r\n\r\n' \
        "$method" "$path" "$host" >&3
    fi
    # Read the whole response as ONE NUL-terminated chunk (-d ''): the
    # header/body split is irrelevant here — only the status line and the
    # body matter, and `IFS= read` would stop at the first \r.
    local chunk=''
    IFS= read -r -d '' chunk <&3 || true
    local status="${chunk%%$'\r'*}"
    status="${status#HTTP/1.1 }"
    status="${status%% *}"
    printf '%s\n%s' "$status" "$chunk"
  )
}

# call HOST PORT METHOD PATH [BODY] [AUTH] — sets STATUS and BODY.
call() {
  local out
  out="$(req "$@")" || { STATUS="000"; BODY=""; return 0; }
  STATUS="${out%%$'\n'*}"
  BODY="${out#*$'\n'}"
}

# json_field FIELD — first "FIELD":"value" in $BODY.
json_field() {
  printf '%s' "$BODY" | sed -n "s/.*\"$1\":\"\\([^\"]*\\)\".*/\\1/p" | head -1
}

# json_array_first FIELD — first element of a JSON array field, e.g. the
# first id in "Resources":[...] (arrays serialize as objects here).
json_array_first() {
  # First "id" after the FIELD array opener (nested objects in between
  # are fine — the first id in a SCIM ListResponse is the resource's).
  printf '%s' "$BODY" | sed -n "s/.*\"$1\":\[.*\"id\":\"\\([^\"]*\\)\".*/\\1/p" | head -1
}

# wait_tcp HOST PORT DESC — poll until the port answers.
wait_tcp() {
  local i
  for i in $(seq 1 60); do
    if (exec 3<>"/dev/tcp/$1/$2") 2>/dev/null; then
      return 0
    fi
    sleep 2
  done
  echo "keycloak-init: $3 ($1:$2) never came up" >&2
  return 1
}

# --- Keycloak master token --------------------------------------------------

echo "keycloak-init: waiting for Keycloak..."
wait_tcp "$KC_HOST" "$KC_PORT" "Keycloak"
KC_TOKEN=""
for i in $(seq 1 30); do
  # The token endpoint wants form encoding (not JSON), so this one call is
  # raw: POST the form, read the status + body.
  (
    exec 3<>"/dev/tcp/${KC_HOST}/${KC_PORT}" || exit 1
    body="grant_type=password&client_id=admin-cli&username=admin&password=${MASTER_SECRET}"
    printf 'POST /realms/master/protocol/openid-connect/token HTTP/1.1\r\nHost: %s\r\nContent-Type: application/x-www-form-urlencoded\r\nContent-Length: %d\r\nConnection: close\r\n\r\n%s' \
      "$KC_HOST" "${#body}" "$body" >&3
    # Read the whole response as ONE NUL-terminated chunk (-d ''): the
    # header/body split is irrelevant here — only the status line and the
    # access_token matter, and `IFS= read` would stop at the first \r.
    chunk=''
    IFS= read -r -d '' chunk <&3 || true
    status="${chunk%%$'\r'*}" ; status="${status#HTTP/1.1 }" ; status="${status%% *}"
    printf '%s\n%s' "$status" "$chunk"
  ) > /tmp/kc-token.out || true
  STATUS="$(head -1 /tmp/kc-token.out)"
  BODY="$(tail -n +2 /tmp/kc-token.out)"
  KC_TOKEN="$(json_field access_token)"
  [ -n "$KC_TOKEN" ] && break
  sleep 2
done
[ -n "$KC_TOKEN" ] || { echo "keycloak-init: master token never arrived" >&2; exit 1; }
echo "keycloak-init: Keycloak ready."

# --- SCIM key ---------------------------------------------------------------

echo "keycloak-init: waiting for the API..."
wait_tcp "$API_HOST" "$API_PORT" "API"
echo "keycloak-init: waiting for the IdP SCIM surface..."
wait_tcp "$IDP_HOST" "$IDP_PORT" "IdP"

if [ -s "$SCIM_KEY_FILE" ]; then
  SCIM_KEY="$(cat "$SCIM_KEY_FILE")"
  echo "keycloak-init: reusing SCIM key from $SCIM_KEY_FILE"
else
  # Sign in as admin (the seed registers it first; retry until it lands).
  BEARER=""
  for i in $(seq 1 30); do
    call "$API_HOST" "$API_PORT" POST /api/login '{"username":"admin","password":"admin-password"}'
    if [ "$STATUS" = "200" ]; then
      BEARER="$(json_field access_token)"
      [ -n "$BEARER" ] && break
    fi
    sleep 2
  done
  [ -n "$BEARER" ] || { echo "keycloak-init: admin login never succeeded" >&2; exit 1; }
  call "$API_HOST" "$API_PORT" POST /api/scim/keys '{"description":"keycloak dev connector"}' "$BEARER"
  case "$STATUS" in
    201) ;;
    *) echo "keycloak-init: create SCIM key: HTTP ${STATUS:-unknown}: $BODY" >&2; exit 1 ;;
  esac
  SCIM_KEY="$(json_field plaintext)"
  [ -n "$SCIM_KEY" ] || { echo "keycloak-init: SCIM key response carried no plaintext" >&2; exit 1; }
  mkdir -p "$(dirname "$SCIM_KEY_FILE")"
  umask 077
  printf '%s' "$SCIM_KEY" > "${SCIM_KEY_FILE}.tmp"
  mv "${SCIM_KEY_FILE}.tmp" "$SCIM_KEY_FILE"
  chmod 600 "$SCIM_KEY_FILE"
  echo "keycloak-init: minted SCIM key -> $SCIM_KEY_FILE"
fi

# --- Push users + groups -----------------------------------------------------

# kc_user_id USERNAME — the Keycloak UUID for a realm user.
kc_user_id() {
  call "$KC_HOST" "$KC_PORT" GET "/admin/realms/${REALM}/users?username=$1&exact=true" "" "$KC_TOKEN"
  json_field id
}

# kc_group_id NAME — the Keycloak UUID for a realm group. Sets KC_GROUP_ID
# (globals, not stdout: the caller needs STATUS/BODY intact for its own
# call, and $(...) would swallow them anyway).
kc_group_id() {
  call "$KC_HOST" "$KC_PORT" GET "/admin/realms/${REALM}/groups?search=$1" "" "$KC_TOKEN"
  KC_GROUP_ID="$(json_field id)"
}

push_user() {
  local username="$1" given="$2" family="$3" email="$4" uuid="$5"
  local doc="{\"schemas\":[\"urn:ietf:params:scim:schemas:core:2.0:User\"],\"userName\":\"$username\",\"name\":{\"givenName\":\"$given\",\"familyName\":\"$family\"},\"emails\":[{\"value\":\"$email\",\"type\":\"primary\",\"primary\":true}],\"externalId\":\"$uuid\",\"active\":true}"
  call "$IDP_HOST" "$IDP_PORT" POST /scim/v2/Users "$doc" "$SCIM_KEY"
  case "$STATUS" in
    201|200) echo "keycloak-init: user $username -> $STATUS" ;;
    409) echo "keycloak-init: user $username already exists (409); refreshing via PUT" ;;
    *) echo "keycloak-init: user $username: HTTP ${STATUS:-unknown}: $BODY" >&2; return 1 ;;
  esac
  if [ "$STATUS" = "409" ]; then
    # Resolve by externalId first (the stable Keycloak UUID), then by
    # userName — a realm re-import regenerates UUIDs, so the stored row
    # may carry the OLD externalId while the userName still matches.
    call "$IDP_HOST" "$IDP_PORT" GET "/scim/v2/Users?filter=externalId%20eq%20%22$uuid%22" "" "$SCIM_KEY"
    local sid
    sid="$(json_array_first Resources)"
    if [ -z "$sid" ]; then
      call "$IDP_HOST" "$IDP_PORT" GET "/scim/v2/Users?filter=userName%20eq%20%22$username%22" "" "$SCIM_KEY"
      sid="$(json_array_first Resources)"
    fi
    [ -n "$sid" ] || { echo "keycloak-init: could not resolve SCIM id for $username" >&2; return 1; }
    # Refresh WITHOUT externalId: it is immutable server-side, and a realm
    # re-import regenerates the UUIDs (the stored one wins).
    local refresh_doc="{\"schemas\":[\"urn:ietf:params:scim:schemas:core:2.0:User\"],\"userName\":\"$username\",\"name\":{\"givenName\":\"$given\",\"familyName\":\"$family\"},\"emails\":[{\"value\":\"$email\",\"type\":\"primary\",\"primary\":true}],\"active\":true}"
    call "$IDP_HOST" "$IDP_PORT" PUT "/scim/v2/Users/$sid" "$refresh_doc" "$SCIM_KEY"
    case "$STATUS" in
      200) echo "keycloak-init: user $username refreshed (PUT 200)" ;;
      *) echo "keycloak-init: user $username PUT: HTTP ${STATUS:-unknown}: $BODY" >&2; return 1 ;;
    esac
  fi
}

push_group() {
  local name="$1" desc="$2" shift
  local members_doc="[]" member_uuid
  local -a member_args=("$@")
  if [ "${#member_args[@]}" -gt 0 ]; then
    members_doc="["
    local first=1
    for member_uuid in "${member_args[@]}"; do
      [ "$first" = 1 ] || members_doc+=","
      members_doc+="{\"value\":\"$member_uuid\",\"displayName\":\"$member_uuid\"}"
      first=0
    done
    members_doc+="]"
  fi
  local doc="{\"schemas\":[\"urn:ietf:params:scim:schemas:core:2.0:Group\"],\"displayName\":\"$name\",\"description\":\"$desc\",\"members\":$members_doc}"
  call "$IDP_HOST" "$IDP_PORT" POST /scim/v2/Groups "$doc" "$SCIM_KEY"
  case "$STATUS" in
    201) echo "keycloak-init: group $name -> 201" ;;
    *) echo "keycloak-init: group $name: HTTP ${STATUS:-unknown}: $BODY" >&2; return 1 ;;
  esac
}

ALICE_UUID="$(kc_user_id alice)"
BOB_UUID="$(kc_user_id bob)"
CAROL_UUID="$(kc_user_id carol)"
[ -n "$ALICE_UUID" ] && [ -n "$BOB_UUID" ] && [ -n "$CAROL_UUID" ] || {
  echo "keycloak-init: could not resolve Keycloak user ids (alice=$ALICE_UUID bob=$BOB_UUID carol=$CAROL_UUID)" >&2; exit 1; }
echo "keycloak-init: Keycloak users: alice=$ALICE_UUID bob=$BOB_UUID carol=$CAROL_UUID"

push_user alice Alice Operator alice@example.com "$ALICE_UUID"
push_user bob Bob Viewer bob@example.com "$BOB_UUID"
push_user carol Carol Nobody carol@example.com "$CAROL_UUID"

# Assign Keycloak group membership (the realm import carries no members):
# alice -> Operators, bob -> Viewers. The OIDC groups claim then carries
# them, and the SCIM push below mirrors the same membership.
for pair in "Operators:$ALICE_UUID" "Viewers:$BOB_UUID"; do
  gid="${pair%%:*}"
  uid="${pair#*:}"
  kc_group_id "$gid"
  [ -n "$KC_GROUP_ID" ] || { echo "keycloak-init: could not resolve Keycloak group $gid" >&2; exit 1; }
  call "$KC_HOST" "$KC_PORT" PUT "/admin/realms/${REALM}/users/$uid/groups/$KC_GROUP_ID" "" "$KC_TOKEN"
  case "$STATUS" in
    204|200) echo "keycloak-init: Keycloak group $gid += $uid" ;;
    *) echo "keycloak-init: Keycloak group $gid membership: HTTP ${STATUS:-unknown}: $BODY" >&2; exit 1 ;;
  esac
done

push_group Operators "Dev-stack group: maps to the Cdrom operator role." "$ALICE_UUID"
push_group Viewers "Dev-stack group: maps to the Cdrom viewer role." "$BOB_UUID"

# Put the groups claim mapper on the PROFILE scope (realm-wide, so every
# client gets it): the realm import's per-client mapper lands on a
# "groups" scope that Keycloak never attaches by default, so without this
# the id_token carries no groups claim. Idempotent: skip when present.
call "$KC_HOST" "$KC_PORT" GET "/admin/realms/${REALM}/client-scopes" "" "$KC_TOKEN"
PROFILE_SCOPE_ID="$(printf '%s' "$BODY" | perl -ne 'while(/"id":"([^"]+)"[^}]*?"name":"profile"/g){print "$1\n"}' | head -1)"
if [ -n "$PROFILE_SCOPE_ID" ]; then
  call "$KC_HOST" "$KC_PORT" GET "/admin/realms/${REALM}/client-scopes/$PROFILE_SCOPE_ID/protocol-mappers/models" "" "$KC_TOKEN"
  if printf '%s' "$BODY" | grep -q 'oidc-group-membership-mapper'; then
    echo "keycloak-init: groups mapper already on profile scope"
  else
    mapper='{"name":"groups","protocol":"openid-connect","protocolMapper":"oidc-group-membership-mapper","config":{"claim.name":"groups","include.top.level.groups":"true","full.path":"false","id.token.claim":"true","access.token.claim":"true"}}'
    call "$KC_HOST" "$KC_PORT" POST "/admin/realms/${REALM}/client-scopes/$PROFILE_SCOPE_ID/protocol-mappers/models" "$mapper" "$KC_TOKEN"
    case "$STATUS" in
      201) echo "keycloak-init: groups mapper added to profile scope" ;;
      *) echo "keycloak-init: groups mapper: HTTP ${STATUS:-unknown}: $BODY" >&2; exit 1 ;;
    esac
  fi
else
  echo "keycloak-init: could not resolve the profile client scope" >&2; exit 1
fi

echo "keycloak-init: done."
echo "  OIDC:  http://keycloak:8180/realms/cdrom (client cdrom-ui)"
echo "  users: alice/alice-password (Operators), bob/bob-password (Viewers), carol/carol-password (no groups)"
echo "  SCIM:  http://idp:7104/scim/v2 (key in $SCIM_KEY_FILE)"
