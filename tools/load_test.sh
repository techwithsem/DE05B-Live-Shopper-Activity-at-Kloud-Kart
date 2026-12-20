#!/usr/bin/env bash
# one load-test step: drive the generator at a fixed rate, then report the rate achieved,
# landed-to-queryable latency, and the cpu and memory of the container under test.
#
# usage (git bash, from the project folder, with the job under test already running):
#   tools/load_test.sh <stream name> <container name> <events per second> <minutes> [--flash-sale]
# example:
#   tools/load_test.sh events_v1 de05b-spark-1 79 5
set -euo pipefail
export MSYS_NO_PATHCONV=1

if (($# < 4)); then
    sed -n 2,9p "$0" >&2
    exit 2
fi
stream=$1 container=$2 rate=$3 minutes=$4
extra=()
if [[ ${5:-} == --flash-sale ]]; then
    extra=(--flash-sale)
fi

cd "$(dirname "$0")/.."
mkdir -p logs
cohort=$(grep -E '^COHORT=' .env | cut -d= -f2-)
step="${stream}_rate${rate}${extra:+_flash}"
gen_log="logs/load_${step}.log"
stats="logs/load_${step}_stats.csv"
: >"$stats"

# docker breaks when c: fills up (lab 05a), so refuse to start with under 900 mb free
free_mb=$(df -m --output=avail /c | tail -1 | tr -d ' ')
if ((free_mb < 900)); then
    echo "only ${free_mb} MB free on C:, not starting" >&2
    exit 1
fi

# sample cpu and memory every 5 s; docker reports cpu as a share of one cpu
sample() {
    while true; do
        docker stats --no-stream --format '{{.CPUPerc}},{{.MemUsage}}' "$container" |
            sed "s/^/$(date -u +%T),/" >>"$stats"
        sleep 5
    done
}
sample &
sampler=$!
trap 'kill "$sampler" 2>/dev/null || true' EXIT

since=$(date -u +%FT%TZ)
./.venv/Scripts/python.exe -u "resources Module 05/resources Module 5B/event_generator.py" \
    --cohort "$cohort" --out ./landing --rate "$rate" --minutes "$minutes" "${extra[@]}" \
    >"$gen_log" 2>&1
until=$(date -u +%FT%TZ)

# the last files need a batch or two; measuring at once would leave them out
sleep 30
kill "$sampler" 2>/dev/null || true

echo "step ${step}: ${since} to ${until}, container ${container}"
grep -o 'achieved .*events/s against a target of [0-9.]*' "$gen_log" || echo "no rate line in ${gen_log}"
docker compose exec -T spark python3 /opt/kloudkart/jobs/latency.py "$stream" "$since" "$until"
# cpu: mean and peak in cpus; memory: peak in mib (docker prints mib or gib)
awk -F, '
    { cpu = $2; sub(/%/, "", cpu); cpu /= 100; sum += cpu; n++; if (cpu > peak) peak = cpu
      split($3, used, " / "); mem = used[1] + 0
      if (used[1] ~ /GiB/) mem *= 1024
      if (mem > top) top = mem }
    END { if (n) printf "cpu mean %.2f, peak %.2f of 2 cpus; memory peak %.0f MiB of 4096 MiB (%d samples)\n", sum / n, peak, top, n }
' "$stats"
