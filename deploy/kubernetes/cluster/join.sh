# Run by each pod's `join` container (statefulset.yaml; docs/operations/kubernetes.md, "How a pod joins").
# Once this pod's Server has started, it makes the Node a member of the cluster. A new Server's
# Catalog is at version 0; a join, a create or any other change moves it on, but not its own new
# address or release, so a pod upgraded before its join ran still joins.
# - A Node past version 0 does nothing: a member restarted on its volume rejoins by itself,
#   whichever pods are up, and a Server of the base keeps its Collections as the first Node.
# - Pod 0 starts a new cluster, its own, once every other pod said that it is new too: it asks each
#   at its address, ready or not (thoth-headless), as those of a cluster that restarts turn ready
#   minutes after they can say what they hold. One past version 0 is of a cluster, which pod 0
#   joins as any other. One whose Server is starting may be: pod 0 waits until it says. Where
#   fewer than THOTH_PODS (statefulset.yaml) have an address, or one does not answer, pod 0 waits
#   for 5 minutes, then starts without them: a new deploy with a broken pod comes up, but so does
#   an empty cluster where an outage keeps a cluster's other pods away for longer.
# - Any other pod joins through thoth-join, the cluster port of the ready pods, all members: so
#   never a pod that is itself waiting to join, as pod 0 back on an empty volume, which the
#   cluster refuses while it lists the old Node at its address.
# Each failure is logged once (`kubectl logs <pod> -c join`) and retried for 5 minutes; then it
# exits 1, and the container restarts to try again.
set -u
key=$(grep -m1 . /etc/thoth/keys/management.keys)
deadline=$(($(date +%s) + 300))

# Logs `$1` unless it was the last thing logged.
last=
say() {
  [ "$1" = "$last" ] || echo "thoth join: $1" >&2
  last=$1
}
# Logs `$1`, and waits before the next try; exits 1 once the deadline is past.
retry() {
  say "$1"
  [ "$(date +%s)" -lt "$deadline" ] || exit 1
  sleep 2
}
# The Catalog version of the Node listing at `$1`; `starting` if its Server is, `silent` if it does
# not answer.
version() {
  listing=$(curl -s --max-time 5 -w ' %{http_code}' "$1/cluster/nodes") || { echo silent; return; }
  case $listing in
    *" 200") echo "$listing" | grep -o '"version":[0-9]*' | cut -d: -f2 ;;
    *) echo starting ;;
  esac
}
# Whether pod 0 starts a cluster: returns once it knows, 0 if it does. Counts a pod by address:
# thoth-headless of two IP families would count each twice, and miss one that has none.
alone() {
  quiet=$(date +%s) # Since when no pod is starting, those left silent or with no address.
  while :; do
    itself= others=0 starting= silent=
    for address in $(getent ahosts thoth-headless | cut -d' ' -f1 | sort -u); do
      case " $(hostname -I) " in *" $address "*) itself=1 && continue ;; esac
      others=$((others + 1))
      case $address in *:*) address="[$address]" ;; esac
      case $(version "http://$address:8081") in
        0) ;;
        starting) starting="$starting $address" ;;
        silent | '') silent="$silent $address" ;;
        *) return 1 ;;
      esac
    done
    missing=$((${THOTH_PODS:-3} - 1 - others))
    left="${silent:+no answer from$silent; }$([ "$missing" -le 0 ] || echo "$missing other pods have no address; ")"
    if [ -z "$itself" ]; then
      # It lists this pod, not ready either: until it does, it says nothing of the others.
      retry "waiting for the DNS to list this pod at thoth-headless"
      quiet=$(date +%s)
    elif [ -n "$starting" ]; then
      retry "waiting to hear whether the pods at$starting are of a cluster: their Servers are starting"
      quiet=$(date +%s)
    elif [ -n "$left" ] && [ $(($(date +%s) - quiet)) -lt 300 ]; then
      say "waiting 5 minutes for the other pods, which may be of a cluster: ${left%; }"
      sleep 2
    else
      say "starts a new cluster: $others other pods seen, none of a cluster${left:+; ${left%; }}"
      return 0
    fi
  done
}

while own=$(version http://127.0.0.1:8081); [ -z "${own%%[!0-9]*}" ]; do
  retry "waiting for this pod's Server to start"
done
[ "$own" -gt 0 ] && exit 0
pod=$(hostname)
[ "$pod" = "${pod%-*}-0" ] && alone && exit 0
while :; do
  answer=$(curl -s --max-time 60 -w ' %{http_code}' -X POST \
    -H "authorization: Bearer $key" -H 'content-type: application/json' \
    -d '{"address":"thoth-join:8082"}' http://127.0.0.1:8081/cluster/join)
  case $answer in *" 200") exit 0 ;; esac
  retry "joining through thoth-join:8082: $answer"
done
