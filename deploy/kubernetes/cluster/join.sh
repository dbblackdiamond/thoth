# Run by each pod's `join` container (statefulset.yaml; docs/operations/kubernetes.md, "How a pod joins").
# Once this pod's Server has started, it makes the Node a member of the cluster. A new Server's
# Catalog is at version 0; a join, a create or any other change moves it on, but not its own new
# address or release, so a pod upgraded before its join ran still joins.
# - A Node past version 0 does nothing: a member restarted on its volume rejoins by itself,
#   whichever pods are up, and a Server of the base keeps its Collections as the first Node.
# - Pod 0 starts a new cluster when no ready pod answers past version 0 (thoth-admin).
# - Any other pod joins through thoth-join, the cluster port of the ready pods, all members: so
#   never a pod that is itself waiting to join, as pod 0 back on an empty volume, which the
#   cluster refuses while it lists the old Node at its address.
# Each failure is logged once (`kubectl logs <pod> -c join`) and retried for 5 minutes; then it
# exits 1, and the container restarts to try again.
set -u
key=$(grep -m1 . /etc/thoth/keys/management.keys)
deadline=$(($(date +%s) + 300))

# Logs `$1` unless the last try logged it too, and waits before the next; exits 1 once the
# deadline is past.
last=
retry() {
  [ "$1" = "$last" ] || echo "thoth join: $1" >&2
  last=$1
  [ "$(date +%s)" -lt "$deadline" ] || exit 1
  sleep 2
}
# The Catalog version of the Node listing at `$1`, 0 if it does not answer.
version() {
  v=$(curl -sf --max-time 5 "$1/cluster/nodes" | grep -o '"version":[0-9]*' | cut -d: -f2)
  echo "${v:-0}"
}

until curl -sf --max-time 5 -o /dev/null http://127.0.0.1:8081/cluster/nodes; do
  retry "waiting for this pod's Server to start"
done
[ "$(version http://127.0.0.1:8081)" -gt 0 ] && exit 0
pod=$(hostname)
[ "$pod" = "${pod%-*}-0" ] && [ "$(version http://thoth-admin:8081)" -eq 0 ] && exit 0
while :; do
  answer=$(curl -s --max-time 60 -w ' %{http_code}' -X POST \
    -H "authorization: Bearer $key" -H 'content-type: application/json' \
    -d '{"address":"thoth-join:8082"}' http://127.0.0.1:8081/cluster/join)
  case $answer in *" 200") exit 0 ;; esac
  retry "joining through thoth-join:8082: $answer"
done
