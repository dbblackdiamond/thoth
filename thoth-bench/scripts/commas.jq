# /stats for a person: each number rounded and written with thousands separators, as a string
# (scripts read /stats itself). jq 1.6 or later:
#   watch -n 2 "curl -s $ADMIN/stats | jq -f $REPO/thoth-bench/scripts/commas.jq"
walk(if type == "number" then
  (. + 0.5 | floor) as $n
  | (if $n < 0 then -$n else $n end | tostring | [match("[0-9]{1,3}(?=([0-9]{3})*$)"; "g").string] | join(","))
  | if $n < 0 then "-" + . else . end
else . end)
