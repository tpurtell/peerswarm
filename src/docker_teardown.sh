# PeerSwarm job-owned labelled Docker container teardown.
# Discovers running containers matching `io.peerswarm.job_id=<id>` (and fallback
# `io.peerswarm.unit=<unit>`), verifies ownership (excluding foreign workspace /
# job / unit / generation containers and failing closed on auto-restart policies),
# issues `docker stop -t <grace>`, falls back to `docker kill` if still running,
# runs bounded `docker wait`, and re-verifies `docker ps` is empty.
#
# Positional args:
#   $1 = workspace_id (64 lowercase hex chars, or empty)
#   $2 = job_id (positive integer, or empty)
#   $3 = unit_name (non-empty systemd unit name, or empty)
#   $4 = generation (32 lowercase hex chars, or empty)
#   $5 = stop_grace_secs (positive integer, default 10)
#   $6 = wait_timeout_secs (positive integer, default 10)
set -uo pipefail

ws=${1:-}
jid=${2:-}
unit=${3:-}
gen=${4:-}
stop_grace=${5:-10}
wait_timeout=${6:-10}

if [[ -z "$jid" && -z "$unit" ]]; then
  echo "PEERSWARM_DOCKER_TEARDOWN=CLEAR"
  exit 0
fi
if [[ -n "$ws" && ! "$ws" =~ ^[0-9a-f]{64}$ ]]; then
  echo "PEERSWARM_DOCKER_TEARDOWN=ERROR invalid workspace id" >&2
  exit 2
fi
if [[ -n "$jid" && ! "$jid" =~ ^[1-9][0-9]*$ ]]; then
  echo "PEERSWARM_DOCKER_TEARDOWN=ERROR invalid job id" >&2
  exit 2
fi
if [[ -n "$gen" && ! "$gen" =~ ^[0-9a-f]{32}$ ]]; then
  echo "PEERSWARM_DOCKER_TEARDOWN=ERROR invalid generation" >&2
  exit 2
fi
if [[ ! "$stop_grace" =~ ^[1-9][0-9]*$ ]]; then
  stop_grace=10
fi
if [[ ! "$wait_timeout" =~ ^[1-9][0-9]*$ ]]; then
  wait_timeout=10
fi

unset DOCKER_CONTEXT DOCKER_HOST DOCKER_TLS_VERIFY DOCKER_CERT_PATH
if ! command -v docker >/dev/null 2>&1; then
  echo "PEERSWARM_DOCKER_TEARDOWN=NO_DOCKER"
  exit 0
fi

D=(docker --host unix:///var/run/docker.sock)
HAS_TIMEOUT=0
if command -v timeout >/dev/null 2>&1; then
  HAS_TIMEOUT=1
fi

run_bounded() {
  local secs="$1"
  shift
  if [[ "$HAS_TIMEOUT" -eq 1 ]]; then
    timeout --kill-after=2s "${secs}s" "$@"
  else
    "$@"
  fi
}

id_in_list() {
  local needle="$1" haystack="$2" item
  while IFS= read -r item; do
    [[ "$item" == "$needle" ]] && return 0
  done <<<"$haystack"
  return 1
}

list_candidate_ids() {
  local line
  local -A seen=()
  if [[ -n "$jid" ]]; then
    local out_j
    if ! out_j=$(run_bounded 10 "${D[@]}" ps -q --no-trunc --filter "label=io.peerswarm.job_id=$jid"); then
      echo "PEERSWARM_DOCKER_TEARDOWN=ERROR docker ps (job_id) failed" >&2
      return 1
    fi
    while IFS= read -r line; do
      [[ -n "$line" ]] || continue
      if [[ ! "$line" =~ ^[0-9a-f]{64}$ ]]; then
        echo "PEERSWARM_DOCKER_TEARDOWN=ERROR non-full container ID" >&2
        return 1
      fi
      if [[ -z "${seen[$line]+x}" ]]; then
        seen["$line"]=1
        printf '%s\n' "$line"
      fi
    done <<<"$out_j"
  fi
  if [[ -n "$unit" ]]; then
    local out_u
    if ! out_u=$(run_bounded 10 "${D[@]}" ps -q --no-trunc --filter "label=io.peerswarm.unit=$unit"); then
      echo "PEERSWARM_DOCKER_TEARDOWN=ERROR docker ps (unit) failed" >&2
      return 1
    fi
    while IFS= read -r line; do
      [[ -n "$line" ]] || continue
      if [[ ! "$line" =~ ^[0-9a-f]{64}$ ]]; then
        echo "PEERSWARM_DOCKER_TEARDOWN=ERROR non-full container ID" >&2
        return 1
      fi
      if [[ -z "${seen[$line]+x}" ]]; then
        seen["$line"]=1
        printf '%s\n' "$line"
      fi
    done <<<"$out_u"
  fi
  return 0
}

fmt='{{.Id}}|{{with .Config.Labels}}{{with index . "io.peerswarm.managed"}}{{.}}{{end}}{{end}}|{{with .Config.Labels}}{{with index . "io.peerswarm.workspace"}}{{.}}{{end}}{{end}}|{{with .Config.Labels}}{{with index . "io.peerswarm.job_id"}}{{.}}{{end}}{{end}}|{{with .Config.Labels}}{{with index . "io.peerswarm.unit"}}{{.}}{{end}}{{end}}|{{with .Config.Labels}}{{with index . "io.peerswarm.generation"}}{{.}}{{end}}{{end}}|{{.HostConfig.RestartPolicy.Name}}|{{.State.Running}}'

declare -A foreign_ids=()
declare -A stopped_once=()
declare -A killed_once=()
stopped_count=0
stop_cmd_budget=$((stop_grace + 5))

# Classify one candidate container ID.
# Sets `classify_result` to:
#   foreign  - belongs to another workspace/job/unit/generation (skip)
#   gone     - disappeared between ps and inspect (already exited/removed)
#   owned    - belongs to this job and running (needs stop/kill/wait)
#   exiting  - belongs to this job and Running=false (needs bounded wait)
# Returns non-zero on fail-closed error (already logged to stderr).
classify_container() {
  local id="$1"
  classify_result=""
  if [[ -n "${foreign_ids[$id]+x}" ]]; then
    classify_result="foreign"
    return 0
  fi
  local inspected
  if ! inspected=$(run_bounded 10 "${D[@]}" inspect --type container --format "$fmt" "$id" 2>/dev/null); then
    local check_ids
    if ! check_ids=$(list_candidate_ids); then
      return 1
    fi
    if id_in_list "$id" "$check_ids"; then
      echo "PEERSWARM_DOCKER_TEARDOWN=ERROR docker inspect failed for still-running container ${id:0:12}" >&2
      return 1
    fi
    classify_result="gone"
    return 0
  fi
  local actual managed c_ws c_jid c_unit c_gen restart running extra
  IFS='|' read -r actual managed c_ws c_jid c_unit c_gen restart running extra <<<"$inspected"
  if [[ "$actual" != "$id" || -n "$extra" || "$inspected" == *$'\n'* || ( "$running" != "true" && "$running" != "false" ) ]]; then
    echo "PEERSWARM_DOCKER_TEARDOWN=ERROR container ${id:0:12} failed identity verification" >&2
    return 1
  fi
  if [[ -n "$ws" && -n "$c_ws" && "$c_ws" != "$ws" ]]; then
    foreign_ids["$id"]=1
    classify_result="foreign"
    return 0
  fi
  if [[ -n "$jid" && -n "$c_jid" && "$c_jid" != "$jid" ]]; then
    foreign_ids["$id"]=1
    classify_result="foreign"
    return 0
  fi
  if [[ -n "$unit" && -n "$c_unit" && "$c_unit" != "$unit" ]]; then
    foreign_ids["$id"]=1
    classify_result="foreign"
    return 0
  fi
  if [[ -n "$gen" && -n "$c_gen" && "$c_gen" != "$gen" ]]; then
    foreign_ids["$id"]=1
    classify_result="foreign"
    return 0
  fi
  if [[ "$managed" == "ephemeral-job" && -n "$ws" && -z "$c_ws" ]]; then
    echo "PEERSWARM_DOCKER_TEARDOWN=ERROR ephemeral container ${id:0:12} missing workspace label" >&2
    return 1
  fi
  local matched=0
  if [[ -n "$jid" && "$c_jid" == "$jid" ]]; then
    matched=1
  fi
  if [[ -n "$unit" && "$c_unit" == "$unit" ]]; then
    matched=1
  fi
  if [[ "$matched" -ne 1 ]]; then
    echo "PEERSWARM_DOCKER_TEARDOWN=ERROR container ${id:0:12} label mismatch" >&2
    return 1
  fi
  local restart_lc=${restart,,}
  if [[ -n "$restart_lc" && "$restart_lc" != "no" ]]; then
    echo "PEERSWARM_DOCKER_TEARDOWN=STILL_RUNNING container ${id:0:12} has restart policy $restart_lc" >&2
    return 1
  fi
  if [[ "$running" == "true" ]]; then
    classify_result="owned"
  else
    classify_result="exiting"
  fi
  return 0
}

for pass in 1 2; do
  if ! ids=$(list_candidate_ids); then
    exit 1
  fi
  owned_ids=()
  exiting_ids=()
  while IFS= read -r id; do
    [[ -n "$id" ]] || continue
    if ! classify_container "$id"; then
      exit 1
    fi
    case "$classify_result" in
      owned) owned_ids+=("$id") ;;
      exiting) exiting_ids+=("$id") ;;
      foreign|gone) ;;
    esac
  done <<<"$ids"

  if [[ "${#owned_ids[@]}" -eq 0 && "${#exiting_ids[@]}" -eq 0 ]]; then
    break
  fi

  if [[ "${#owned_ids[@]}" -gt 0 ]]; then
    acted_on_owned=0
    for id in "${owned_ids[@]}"; do
      if [[ -n "${killed_once[$id]+x}" ]]; then
        continue
      fi
      acted_on_owned=1
      if [[ -z "${stopped_once[$id]+x}" ]]; then
        stopped_once["$id"]=1
        stopped_count=$((stopped_count + 1))
        run_bounded "$stop_cmd_budget" "${D[@]}" stop -t "$stop_grace" "$id" >/dev/null 2>&1 || true
      fi

      still_alive=0
      if cur_ids=$(list_candidate_ids); then
        if id_in_list "$id" "$cur_ids"; then
          still_alive=1
        fi
      else
        exit 1
      fi

      if [[ "$still_alive" -eq 1 ]]; then
        killed_once["$id"]=1
        run_bounded 5 "${D[@]}" kill "$id" >/dev/null 2>&1 || true
      fi

      run_bounded "$wait_timeout" "${D[@]}" wait "$id" >/dev/null 2>&1 || true
    done
    if [[ "$acted_on_owned" -eq 0 && "${#exiting_ids[@]}" -eq 0 ]]; then
      break
    fi
  fi

  if [[ "${#exiting_ids[@]}" -gt 0 ]]; then
    for id in "${exiting_ids[@]}"; do
      run_bounded "$wait_timeout" "${D[@]}" wait "$id" >/dev/null 2>&1 || true
    done
  fi
done

if ! final_ids=$(list_candidate_ids); then
  exit 1
fi
remaining_short=()
while IFS= read -r id; do
  [[ -n "$id" ]] || continue
  if [[ -n "${foreign_ids[$id]+x}" ]]; then
    continue
  fi
  if [[ -z "${stopped_once[$id]+x}" ]]; then
    if ! classify_container "$id"; then
      exit 1
    fi
    if [[ "$classify_result" == "foreign" || "$classify_result" == "gone" ]]; then
      continue
    fi
  fi
  remaining_short+=("${id:0:12}")
done <<<"$final_ids"

if [[ "${#remaining_short[@]}" -gt 0 ]]; then
  IFS=','
  joined="${remaining_short[*]}"
  unset IFS
  echo "PEERSWARM_DOCKER_TEARDOWN=STILL_RUNNING ids=$joined" >&2
  exit 1
fi

if [[ "$stopped_count" -gt 0 ]]; then
  echo "PEERSWARM_DOCKER_TEARDOWN=STOPPED count=$stopped_count"
else
  echo "PEERSWARM_DOCKER_TEARDOWN=CLEAR"
fi
exit 0
