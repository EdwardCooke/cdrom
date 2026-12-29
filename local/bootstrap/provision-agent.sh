#!/usr/bin/env bash
#
# provision-agent.sh — DEV-STACK ONLY (Tilt/local compose): provisions the
# dev agent's credential file ONCE, then execs the agent.
#
# The agent (F-30.3) sources its credential exclusively from a FILE and
# refuses to boot without one. Its registration retries with backoff until
# the credential exists, so this script simply:
#
#   1. signs in as admin/admin-password (retried until the seed has
#      registered the first user — the seed and this script race on boot),
#   2. issues a credential via the API's management endpoint
#      (POST /api/agents/{name}/credentials, bearer-attached),
#   3. writes the plaintext JWT to the credential file (0600),
#   4. execs the agent, which picks the file up on its FIRST registration
#      attempt (lazy read: a late-arriving credential settles without a
#      restart).
#
# The volume holding the credential survives `tilt down`, so issuance happens
# only when the file is missing — restarting the stack does not churn
# credentials. DELETE the volume (or the file) to force re-issue.
#
# IMPLEMENTATION NOTE: the Tilt image is debian-slim WITHOUT curl/wget, so
# the issuance call is raw HTTP over bash's /dev/tcp pseudo-device. Fine for
# the dev stack (plaintext, no redirects); do NOT crib this for anything
# hardened.
set -euo pipefail

: "${CDROM_AGENT_NAME:?CDROM_AGENT_NAME must be set}"
: "${CDROM_AGENT_CREDENTIAL_FILE:?CDROM_AGENT_CREDENTIAL_FILE must be set}"
API_HOST="${CDROM_DEV_API_HOST:-api}"
API_PORT="${CDROM_DEV_API_PORT:-8080}"

wait_for_api() {
  # Cold-start patience: the API's router only listens once main reaches
  # Serve, and the IdP must be healthy before the API boots (job-token
  # discovery). Poll the TCP port until it answers (bounded). The probe runs
  # in a SUBSHELL: an `exec 3<>` inside a FUNCTION would mutate the SCRIPT'S
  # descriptor table (functions share the shell), colliding with the real
  # connection below.
  local i
  for i in $(seq 1 60); do
    if (exec 3<>"/dev/tcp/${API_HOST}/${API_PORT}") 2>/dev/null; then
      return 0
    fi
    sleep 1
  done
  echo "bootstrap: API ${API_HOST}:${API_PORT} never came up" >&2
  return 1
}

# post_json PATH BODY — raw HTTP POST (no curl in the slim image): echoes
# the response BODY on 2xx; discards non-2xx bodies and fails. Whole
# exchange in a SUBSHELL so fd 3 never leaks into the script's descriptor
# table. BEARER (when set) is sent as Authorization.
post_json() {
  local path="$1" body="$2"
  (
    exec 3<>"/dev/tcp/${API_HOST}/${API_PORT}" || exit 1
    # Emit the Authorization header only when signed in. (Building it via
    # $(...) would eat the trailing CRLF and glue it to the next header.)
    if [ -n "${BEARER:-}" ]; then
      printf 'POST %s HTTP/1.1\r\nHost: %s\r\nAuthorization: Bearer %s\r\nContent-Type: application/json\r\nContent-Length: %d\r\nConnection: close\r\n\r\n%s' \
        "$path" "$API_HOST" "$BEARER" "${#body}" "$body" >&3
    else
      printf 'POST %s HTTP/1.1\r\nHost: %s\r\nContent-Type: application/json\r\nContent-Length: %d\r\nConnection: close\r\n\r\n%s' \
        "$path" "$API_HOST" "${#body}" "$body" >&3
    fi
    line='' status='' resp=''
    while IFS= read -r line <&3; do
      line="${line%$'\r'}"
      if [ -z "$status" ]; then
        # Status LINE ("HTTP/1.1 201 Created"): keep the CODE only — the
        # reason phrase varies and would defeat a numeric case pattern.
        status="${line#HTTP/1.1 }"
        status="${status%% *}"
      elif [ -z "$line" ]; then
        : # blank line: headers ended; body follows
      else
        resp+="$line"
      fi
    done
    case "$status" in
      2??) printf '%s' "$resp" ;;
      *) echo "bootstrap: unexpected HTTP '${status:-unknown}' from ${API_HOST}:${API_PORT}${path}" >&2; exit 1 ;;
    esac
  )
}

# issue_credential mints a fresh credential via the API and overwrites the
# credential file atomically (0600). Signs in as admin first (retrying until
# the seed has landed — bounded, so a broken seed fails loudly).
issue_credential() {
  wait_for_api
  BEARER=""
  for i in $(seq 1 60); do
    if login_resp="$(post_json /api/login '{"username":"admin","password":"admin-password"}')"; then
      BEARER="$(printf '%s' "$login_resp" | sed -n 's/.*"access_token":"\([^"]*\)".*/\1/p')"
      [ -n "$BEARER" ] && break
    fi
    sleep 1
  done
  [ -n "$BEARER" ] || { echo "bootstrap: admin login never succeeded" >&2; exit 1; }
  resp="$(post_json "/api/agents/${CDROM_AGENT_NAME}/credentials" '{"description":"dev-stack bootstrap"}')" || { echo "bootstrap: credential issuance failed"; exit 1; }
  # Extract the plaintext JWT from {"credential":{...},"jwt":"..."}.
  jwt="$(printf '%s' "$resp" | sed -n 's/.*"jwt":"\([^"]*\)".*/\1/p')"
  [ -n "$jwt" ] || { echo "bootstrap: response carried no jwt field" >&2; exit 1; }
  mkdir -p "$(dirname "$CDROM_AGENT_CREDENTIAL_FILE")"
  umask 077
  printf '%s' "$jwt" > "${CDROM_AGENT_CREDENTIAL_FILE}.tmp"
  mv "${CDROM_AGENT_CREDENTIAL_FILE}.tmp" "$CDROM_AGENT_CREDENTIAL_FILE"
  chmod 600 "$CDROM_AGENT_CREDENTIAL_FILE"
  echo "bootstrap: wrote $CDROM_AGENT_CREDENTIAL_FILE"
}

# credential_kid_stale reports whether the credential file's JWT header kid
# is absent from the IdP's JWKS (the keyring regenerated — e.g. after a DB
# reset — and the file still holds a token signed with the old key). The
# agent's auto-renew only extends the row's deadline; it never re-signs, so a
# stale-kid file would retry-register forever. Prints 1 when stale, 0 when
# fresh, 2 when undecidable (leave the file alone — the agent retries).
credential_kid_stale() {
  [ -s "$CDROM_AGENT_CREDENTIAL_FILE" ] || return 0
  local hdr kid jwks
  hdr="$(head -c 8192 "$CDROM_AGENT_CREDENTIAL_FILE" | cut -d. -f1 | tr '_-' '/+')"
  # Pad to a multiple of 4 for base64 decoding.
  while [ $(( ${#hdr} % 4 )) -ne 0 ]; do hdr="${hdr}="; done
  kid="$(printf '%s' "$hdr" | base64 -d 2>/dev/null | sed -n 's/.*"kid":"\([^"]*\)".*/\1/p' | head -1)"
  [ -n "$kid" ] || return 2
  # The JWKS is served by the IdP's HTTP surface (idp:7104 on the compose
  # network). Raw /dev/tcp (the slim image has no curl/wget): read the whole
  # response as one NUL-terminated chunk, like the other probes.
  jwks="$( (exec 3<>"/dev/tcp/idp/7104" 2>/dev/null || exit 1
    printf 'GET /jwks HTTP/1.1\r\nHost: idp\r\nConnection: close\r\n\r\n' >&3
    IFS= read -r -d '' chunk <&3 || true
    printf '%s' "$chunk") 2>/dev/null || true)"
  [ -n "$jwks" ] || return 2
  case "$jwks" in
    *"\"kid\":\"$kid\""*) return 0 ;;
    *) return 1 ;;
  esac
}

if [ ! -s "$CDROM_AGENT_CREDENTIAL_FILE" ]; then
  echo "bootstrap: issuing credential for agent '${CDROM_AGENT_NAME}'..."
  issue_credential
else
  # Capture the status explicitly: under `set -e` a bare nonzero return
  # would exit the script before the case runs.
  rc=0
  credential_kid_stale || rc=$?
  case $rc in
    1) echo "bootstrap: credential file's signing key is no longer in the JWKS; re-issuing..."
       issue_credential ;;
    *) echo "bootstrap: credential file already present; skipping issuance" ;;
  esac
fi

exec agent "$@"