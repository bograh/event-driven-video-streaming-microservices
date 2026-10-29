#!/usr/bin/env bash
# End-to-end test of the video pipeline through the gateway (spec 2026-10-23 §7), signed in as real
# users: each registers on Identity's pages and gets a token with the device flow (spec 2026-10-29 §6).
# Start the stack first: deploy/compose/up.sh --apps
# Needs curl, jq, ffmpeg and docker on the host.
set -euo pipefail

GATEWAY="${GATEWAY:-http://localhost:8081}"
TIMEOUT="${TIMEOUT:-300}" # seconds to wait for each asynchronous step
ROOT="$(cd "$(dirname "$0")/../.." && pwd)"
COMPOSE=(docker compose -f "$ROOT/deploy/compose/compose.yaml")
WORK="$(mktemp -d)"
trap 'rm -rf "$WORK"' EXIT

PASSWORD="e2e-password-$RANDOM-$RANDOM"
TOKEN=""     # the current user's bearer token (ADR-0114)
TOKEN_AT=0   # when it was issued, in $SECONDS
TOKEN_JAR="" # that user's cookie jar, signed in on Identity

log() { printf '==> %s\n' "$*" >&2; }
fail() { printf 'FAIL: %s\n' "$*" >&2; exit 1; }

# register JAR EMAIL: signs up on Identity's page through the gateway (ADR-0113); the jar ends up signed in.
register() {
  local jar=$1 email=$2 csrf status
  csrf=$(curl -sS -c "$jar" -b "$jar" "$GATEWAY/auth/register" \
    | grep -o 'name="_csrf"[^>]*value="[^"]*"' | sed 's/.*value="\([^"]*\)".*/\1/')
  [[ -n "$csrf" ]] || fail "no CSRF token on $GATEWAY/auth/register"
  status=$(curl -sS -o /dev/null -w '%{http_code}' -c "$jar" -b "$jar" \
    --data-urlencode "_csrf=$csrf" --data-urlencode "email=$email" --data-urlencode "displayName=E2E" \
    --data-urlencode "password=$PASSWORD" --data-urlencode "confirmPassword=$PASSWORD" "$GATEWAY/auth/register")
  [[ "$status" == 302 ]] || fail "registering $email: expected 302, got $status"
}

# device_token JAR: the device flow for the cli client, approved by the user signed in to JAR (ADR-0114).
device_token() {
  local jar=$1 device user status token
  curl -sS -o "$WORK/device.json" -d client_id=cli -d scope=profile "$GATEWAY/auth/oauth2/device_authorization"
  device=$(jq -r '.device_code // empty' "$WORK/device.json")
  user=$(jq -r '.user_code // empty' "$WORK/device.json")
  [[ -n "$device" && -n "$user" ]] || fail "device authorization: $(head -c 500 "$WORK/device.json")"
  status=$(curl -sS -o /dev/null -w '%{http_code}' -c "$jar" -b "$jar" -H 'Accept: text/html' \
    -G --data-urlencode "user_code=$user" "$GATEWAY/auth/oauth2/device_verification")
  [[ "$status" == 302 ]] || fail "approving the device code: expected 302, got $status"
  curl -sS -o "$WORK/token.json" -d grant_type=urn:ietf:params:oauth:grant-type:device_code -d client_id=cli \
    --data-urlencode "device_code=$device" "$GATEWAY/auth/oauth2/token"
  token=$(jq -r '.access_token // empty' "$WORK/token.json")
  [[ -n "$token" ]] || fail "device token: $(head -c 500 "$WORK/token.json")"
  echo "$token"
}

# sign_in NAME: a new user; their token becomes the current one.
sign_in() {
  TOKEN_JAR="$WORK/jar-$1"
  register "$TOKEN_JAR" "e2e-$1-$RANDOM$RANDOM@example.com"
  TOKEN=$(device_token "$TOKEN_JAR")
  TOKEN_AT=$SECONDS
}

# Access tokens live 5 minutes and the cli client has no refresh token (ADR-0114, ADR-0116): repeat the
# device flow with the same signed-in jar well before expiry.
fresh_token() {
  if (( SECONDS - TOKEN_AT > 240 )); then
    TOKEN=$(device_token "$TOKEN_JAR")
    TOKEN_AT=$SECONDS
  fi
}

# call METHOD URL [JSON]: prints the HTTP status; the body is in $WORK/body. Sends $TOKEN when set.
call() {
  local method=$1 url=$2 data=${3:-}
  local args=(-sS -o "$WORK/body" -w '%{http_code}' -X "$method" "$url")
  if [[ -n "$TOKEN" ]]; then args+=(-H "Authorization: Bearer $TOKEN"); fi
  if [[ -n "$data" ]]; then args+=(-H 'Content-Type: application/json' --data "$data"); fi
  curl "${args[@]}"
}

# expect STATUS METHOD URL [JSON]: like call, but fails unless the status matches.
expect() {
  local want=$1 got
  shift
  fresh_token
  got=$(call "$@")
  [[ "$got" == "$want" ]] || fail "$1 $2: expected $want, got $got: $(head -c 500 "$WORK/body")"
}

wait_for_gateway() {
  local deadline=$((SECONDS + 120))
  until curl -fsS "$GATEWAY/actuator/health" >/dev/null 2>&1; do
    (( SECONDS < deadline )) || fail "the gateway at $GATEWAY is not healthy"
    sleep 2
  done
}

# upload FILE CONTENT_TYPE TITLE: creates the video, PUTs every part, completes the upload; prints the ID.
upload() {
  local file=$1 type=$2 title=$3 size id part_size parts='[]' n url etag
  size=$(stat -c %s "$file")
  expect 201 POST "$GATEWAY/videos" \
    "$(jq -n --arg t "$title" --arg c "$type" --argjson s "$size" '{title: $t, sizeBytes: $s, contentType: $c}')"
  cp "$WORK/body" "$WORK/created.json"
  id=$(jq -r .video.id "$WORK/created.json")
  part_size=$(jq -r .upload.partSizeBytes "$WORK/created.json")
  while read -r n url; do
    dd if="$file" of="$WORK/part" bs="$part_size" skip=$((n - 1)) count=1 status=none
    etag=$(curl -sS -f -H 'Expect:' -T "$WORK/part" -D - -o /dev/null "$url" \
      | tr -d '\r' | awk 'tolower($1) == "etag:" { print $2 }')
    [[ -n "$etag" ]] || fail "video $id part $n: no ETag from the pre-signed PUT"
    parts=$(jq -c --argjson n "$n" --arg e "$etag" '. + [{partNumber: $n, etag: $e}]' <<<"$parts")
  done < <(jq -r '.upload.parts[] | "\(.partNumber) \(.url)"' "$WORK/created.json")
  expect 202 POST "$GATEWAY/videos/$id/complete-upload" "{\"parts\": $parts}"
  echo "$id"
}

# wait_for_video ID JQ_CONDITION: polls GET /videos/{id} until the condition holds; the video is in $WORK/body.
wait_for_video() {
  local id=$1 condition=$2 deadline=$((SECONDS + TIMEOUT))
  while true; do
    expect 200 GET "$GATEWAY/videos/$id"
    jq -e "$condition" "$WORK/body" >/dev/null && return 0
    (( SECONDS < deadline )) || fail "video $id: '$condition' not true after ${TIMEOUT}s: $(jq -c . "$WORK/body")"
    sleep 3
  done
}

# object_count BUCKET PREFIX: the number of objects under the prefix, read inside the compose network.
object_count() {
  "${COMPOSE[@]}" run --rm --no-deps -T --entrypoint aws seaweedfs-init \
    --endpoint-url http://seaweedfs:8333 s3api list-objects-v2 --bucket "$1" --prefix "$2" \
    --query 'length(Contents || `[]`)' --output text
}

wait_for_gateway

log "auth: anonymous writes are refused; two users sign up and get device-flow tokens"
anonymous=$(curl -sS -o /dev/null -w '%{http_code}' -X POST -H 'Content-Type: application/json' --data '{}' "$GATEWAY/videos")
[[ "$anonymous" == 401 ]] || fail "anonymous POST /videos: expected 401, got $anonymous"
sign_in other
OTHER_TOKEN=$TOKEN
sign_in owner
expect 200 GET "$GATEWAY/auth/account"
owner_id=$(jq -r .id "$WORK/body")
[[ $(jq -r '.roles | join(",")' "$WORK/body") == user ]] || fail "new user roles: $(jq -c .roles "$WORK/body")"
log "signed in as $owner_id"

log "case 1: a 10 s 720p test video becomes READY, plays and is deleted"
ffmpeg -hide_banner -loglevel error \
  -f lavfi -i testsrc=duration=10:size=1280x720:rate=30 \
  -f lavfi -i sine=frequency=440:duration=10 \
  -c:v libx264 -pix_fmt yuv420p -c:a aac -shortest "$WORK/test.mp4"
id=$(upload "$WORK/test.mp4" video/mp4 "e2e pipeline")
log "uploaded $id"

other=$(curl -sS -o /dev/null -w '%{http_code}' -H "Authorization: Bearer $OTHER_TOKEN" "$GATEWAY/videos/$id")
[[ "$other" == 404 ]] || fail "another user can see an unfinished video: HTTP $other"

wait_for_video "$id" '.status == "READY" or .status == "FAILED"'
[[ $(jq -r .status "$WORK/body") == READY ]] \
  || fail "video $id failed: $(jq -c '{failureReason, failureDetail}' "$WORK/body")"
renditions=$(jq -c '[.renditions[].name] | sort' "$WORK/body")
[[ "$renditions" == '["360p","720p"]' ]] || fail "renditions: expected [\"360p\",\"720p\"], got $renditions"
log "READY with $renditions"

expect 200 GET "$GATEWAY/videos/$id/playback"
master=$(jq -r .url "$WORK/body")
[[ "$master" == "/media/$id/hls/master.m3u8" ]] || fail "playback URL: $master"
expect 200 GET "$GATEWAY$master"
grep -q '^#EXT-X-STREAM-INF' "$WORK/body" || fail "master playlist has no variants"
variants=$(grep -c '^#EXT-X-STREAM-INF' "$WORK/body")
[[ "$variants" == 2 ]] || fail "master playlist: expected 2 variants, got $variants"
variant=$(grep -v '^#' "$WORK/body" | grep -m1 .)
media_playlist="${master%/*}/$variant"
expect 200 GET "$GATEWAY$media_playlist"
media_dir="${media_playlist%/*}"
init=$(grep -o 'URI="[^"]*"' "$WORK/body" | head -1 | cut -d'"' -f2)
segment=$(grep -v '^#' "$WORK/body" | grep -m1 .)
[[ -n "$init" && -n "$segment" ]] || fail "media playlist $media_playlist has no init or media segment"
expect 200 GET "$GATEWAY$media_dir/$init"
expect 200 GET "$GATEWAY$media_dir/$segment"
[[ -s "$WORK/body" ]] || fail "segment $media_dir/$segment is empty"
range=$(curl -sS -o /dev/null -w '%{http_code}' -H 'Range: bytes=0-99' "$GATEWAY$media_dir/$segment")
[[ "$range" == 206 ]] || fail "range request: expected 206, got $range"
log "master, media playlist, init and segment served through /media"

wait_for_video "$id" '.thumbnailKey != null'
thumbnail=$(jq -r .thumbnailKey "$WORK/body")
type=$(curl -sS -f -o "$WORK/poster.jpg" -w '%{content_type}' "$GATEWAY/media/$thumbnail")
[[ "$type" == image/jpeg && -s "$WORK/poster.jpg" ]] || fail "thumbnail $thumbnail: content type '$type'"
log "thumbnail served"

expect 204 DELETE "$GATEWAY/videos/$id"
expect 404 GET "$GATEWAY/videos/$id/playback"
deadline=$((SECONDS + TIMEOUT))
until [[ $(object_count media "$id/") == 0 && $(object_count uploads "$id/") == 0 ]]; do
  (( SECONDS < deadline )) || fail "video $id: storage prefixes still not empty after ${TIMEOUT}s"
  sleep 3
done
expect 404 GET "$GATEWAY$master"
log "deleted: playback 404 and both storage prefixes empty"

log "case 2: a file that isn't a video fails with INVALID_INPUT"
head -c 200000 /dev/urandom >"$WORK/not-a-video.mp4"
bad=$(upload "$WORK/not-a-video.mp4" video/mp4 "e2e invalid input")
wait_for_video "$bad" '.status == "FAILED" or .status == "READY"'
[[ $(jq -r '.status + " " + (.failureReason // "")' "$WORK/body") == "FAILED INVALID_INPUT" ]] \
  || fail "video $bad: expected FAILED INVALID_INPUT, got $(jq -c '{status, failureReason, failureDetail}' "$WORK/body")"
expect 204 DELETE "$GATEWAY/videos/$bad"
log "FAILED with INVALID_INPUT"

log "case 3: the user deletes their account (ADR-0122)"
expect 204 DELETE "$GATEWAY/auth/account"
TOKEN_AT=$SECONDS # don't repeat the device flow for a deleted user
# The access token stays valid until it expires (ADR-0116), but there is no account behind it any more.
expect 404 GET "$GATEWAY/auth/account"
log "account deleted"

log "PASS"
