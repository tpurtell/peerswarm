# Fixed PeerSwarm job-owned ephemeral cleanup script. Run only with a finite
# outer timeout. No SQLite, user payload evaluation, name-based operations or
# deletion. This is an observation/backstop, NEVER a lease-release proof.
set -euo pipefail
mode=${1:-}; ws=${2:-}; jid=${3:-}; unit=${4:-}; gen=${5:-}; receipt=${6:-}
[[ "$ws" =~ ^[0-9a-f]{64}$ ]] || exit 2
if [[ "$mode" == cleanup ]]; then
  [[ "$jid" =~ ^[1-9][0-9]*$ && "$gen" =~ ^[0-9a-f]{32}$ && "$unit" =~ ^[a-zA-Z0-9_.-]+-r1-${gen}\.service$ ]] || exit 2
elif [[ "$mode" != list ]]; then
  exit 2
fi
unset DOCKER_CONTEXT DOCKER_HOST DOCKER_TLS_VERIFY DOCKER_CERT_PATH
D=(docker --host unix:///var/run/docker.sock)
command -v docker >/dev/null || { echo 'ephemeral cleanup pending: Docker unavailable' >&2; exit 1; }
filters=(--filter label=io.peerswarm.managed=ephemeral-job --filter "label=io.peerswarm.workspace=$ws")
if [[ "$mode" == cleanup ]]; then
  filters+=(--filter "label=io.peerswarm.job_id=$jid" --filter "label=io.peerswarm.unit=$unit" --filter "label=io.peerswarm.generation=$gen")
fi
# Successful filtered inventory is an observation on the exact local daemon.
# An inspection failure (including concurrent --rm) is unknown until a later
# successful inventory observes absence; do not parse localized error text.
list_ids() { "${D[@]}" ps --no-trunc "${filters[@]}" --format '{{.ID}}'; }
fmt='{{.Id}}|{{with .Config.Labels}}{{with index . "io.peerswarm.managed"}}{{.}}{{end}}{{end}}|{{with .Config.Labels}}{{with index . "io.peerswarm.workspace"}}{{.}}{{end}}{{end}}|{{with .Config.Labels}}{{with index . "io.peerswarm.job_id"}}{{.}}{{end}}{{end}}|{{with .Config.Labels}}{{with index . "io.peerswarm.unit"}}{{.}}{{end}}{{end}}|{{with .Config.Labels}}{{with index . "io.peerswarm.generation"}}{{.}}{{end}}{{end}}|{{.HostConfig.RestartPolicy.Name}}|{{.State.Running}}'
ids=$(list_ids) || { echo 'ephemeral cleanup pending: Docker inventory failed' >&2; exit 1; }
while IFS= read -r id; do
  [[ -n "$id" ]] || continue
  if [[ ! "$id" =~ ^[0-9a-f]{64}$ ]]; then
    echo 'ephemeral cleanup pending: non-full Docker ID' >&2
    [[ "$mode" == list ]] && continue
    exit 1
  fi
  if ! inspected=$("${D[@]}" inspect --type container --format "$fmt" "$id"); then
    echo 'ephemeral cleanup pending: Docker inspect failed' >&2
    [[ "$mode" == list ]] && continue
    exit 1
  fi
  IFS='|' read -r actual kind space jobid jobunit jobgen restart running extra <<<"$inspected"
  [[ "$actual" == "$id" && "$kind" == ephemeral-job && "$space" == "$ws" &&
     "$jobid" =~ ^[1-9][0-9]*$ && "$jobgen" =~ ^[0-9a-f]{32}$ &&
     "$jobunit" =~ ^[a-zA-Z0-9_.-]+-r1-${jobgen}\.service$ &&
     ( -z "$restart" || "$restart" == no ) && "$running" == true && -z "$extra" &&
     "$inspected" != *$'\n'* ]] || {
    echo 'ephemeral cleanup pending: container identity, state or restart mismatch' >&2
    [[ "$mode" == list ]] && continue
    exit 1
  }
  if [[ "$mode" == list ]]; then
    printf '%s|%s|%s\n' "$jobid" "$jobunit" "$jobgen"
    continue
  fi
  [[ "$jobid" == "$jid" && "$jobunit" == "$unit" && "$jobgen" == "$gen" ]] || {
    echo 'ephemeral cleanup pending: job generation mismatch' >&2; exit 1;
  }
  # Standard graceful stop (daemon escalates after its configured grace),
  # exact immutable full ID only. No name guessing/kill/rm/force removal.
  if ! "${D[@]}" stop -t 15 "$id" >/dev/null; then
    # --rm may have removed a container while the stop request arrived.
    remaining=$(list_ids) || exit 1
    if grep -Fxq -- "$id" <<<"$remaining"; then
      echo 'ephemeral cleanup pending: stop failed, exact ID still running' >&2; exit 1
    fi
  fi
done <<<"$ids"
if [[ "$mode" == cleanup ]]; then
  observed=$(list_ids) || exit 1
  [[ -z "$observed" ]] || { echo 'ephemeral cleanup pending: generation still has running containers' >&2; exit 1; }
  # A momentary absence cannot rule out an unsettled Docker create/start call.
  # Preserve observation separately; backstop may find a late-labelled child.
  if [[ -n "$receipt" ]]; then
    tmp=$(mktemp -- "$receipt.tmp.XXXXXXXX")
    printf 'peerswarm-ephemeral-observation-v1 %s %s %s %s no-running-observed\n' "$ws" "$jid" "$unit" "$gen" > "$tmp"
    mv -f -- "$tmp" "$receipt"
  fi
  printf 'ephemeral cleanup observation: job %s generation %s no running container observed (not lease proof)\n' "$jid" "$gen" >&2
fi
