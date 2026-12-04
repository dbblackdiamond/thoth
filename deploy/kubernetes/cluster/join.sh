# Run by each pod's `join` container (statefulset.yaml; docs/kubernetes.md, "A cluster of several
# Nodes"). Once this pod's Server has started, it makes the Node a member of the cluster:
# - a Node already in a cluster of several Nodes does nothing: restarted on its volume, it
#   rejoins by itself, whichever pods are up;
# - any other pod on an empty volume joins pod 0's cluster (POST /cluster/join);
# - pod 0 on an empty volume starts the cluster, unless pod 1 lists a cluster of several Nodes
#   (pod 0's volume was lost): it then joins that one, as a new Node, which the cluster refuses
#   while it lists the old one at pod 0's address (docs/kubernetes.md, "A Node lost for good").
# Each failure is logged once (`kubectl logs <pod> -c join`) and retried for 5 minutes; then it
# exits 1, and the container restarts to try again.
set -u
pod=$(hostname)                         # thoth-2
fqdn=$(hostname -f)                     # thoth-2.thoth-headless.thoth.svc.cluster.local
first=${pod%-*}-0
peer=$first
[ "$pod" = "$first" ] && peer=${pod%-*}-1
peer=$peer.${fqdn#*.}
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
# The Nodes listed in the Node listing `$1`.
count() { printf %s "$1" | grep -o '"id":' | wc -l; }

until listing=$(curl -sf --max-time 5 http://127.0.0.1:8081/cluster/nodes); do
  retry "waiting for this pod's Server to start"
done
[ "$(count "$listing")" -gt 1 ] && exit 0
if [ "$pod" = "$first" ]; then
  listing=$(curl -sf --max-time 5 "http://$peer:8081/cluster/nodes") || exit 0
  [ "$(count "$listing")" -gt 1 ] || exit 0
fi
while :; do
  answer=$(curl -s --max-time 60 -w ' %{http_code}' -X POST \
    -H "authorization: Bearer $key" -H 'content-type: application/json' \
    -d "{\"address\":\"$peer:8082\"}" http://127.0.0.1:8081/cluster/join)
  case $answer in *" 200") exit 0 ;; esac
  retry "joining $peer:8082: $answer"
done
