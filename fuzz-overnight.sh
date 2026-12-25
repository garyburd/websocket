#!/bin/bash
# Runs every fuzz target in this package sequentially. Each target gets an
# even share of the time remaining, and a target whose coverage plateaus —
# no "new interesting" input for the cutoff window — is stopped early, so
# its unused share is redistributed to the targets after it. A target that
# finds a failing input does not stop the run: Go saves the input to
# testdata/fuzz/<target>/ (where plain `go test` replays it as a regression
# test) and the script moves on, reporting all failures at the end.
#
# Usage: ./fuzz-overnight.sh [hours] [plateau-minutes]
#   hours            total budget, default 8 (fractions allowed)
#   plateau-minutes  cutoff window without new coverage, default 20
# Overnight: caffeinate -i ./fuzz-overnight.sh

cd "$(dirname "$0")" || exit 1

hours="${1:-8}"
plateau=$(awk -v m="${2:-20}" 'BEGIN { printf "%d", m * 60 }')
deadline=$(($(date +%s) + $(awk -v h="$hours" 'BEGIN { printf "%d", h * 3600 }')))

targets=$(go test -list '^Fuzz' . | grep '^Fuzz')
if [ -z "$targets" ]; then
    echo "no fuzz targets found" >&2
    exit 1
fi
count=$(wc -w <<<"$targets" | tr -d ' ')

logdir="fuzz-logs/$(date +%Y%m%d-%H%M%S)"
mkdir -p "$logdir"
echo "fuzzing $count targets within ${hours}h, plateau cutoff ${plateau}s, logs in $logdir"

# latest_count prints the most recent cumulative "new interesting" count in
# a log, or nothing before the first progress line.
latest_count() {
    grep -o 'new interesting: [0-9]*' "$1" | tail -n 1 | tr -dc '0-9'
}

failed=()
left=$count
for t in $targets; do
    per=$(((deadline - $(date +%s)) / left))
    [ "$per" -lt 60 ] && per=60
    left=$((left - 1))
    log="$logdir/$t.log"

    echo "=== $t (started $(date +%H:%M:%S), budget ${per}s) ==="
    go test -run '^$' -fuzz "^${t}\$" -fuzztime "${per}s" . >"$log" 2>&1 &
    pid=$!

    cut=""
    last_seen=""
    last_change=$(date +%s)
    last_print=$last_change
    while kill -0 "$pid" 2>/dev/null; do
        sleep 5
        # Echo the latest progress line once a minute; the log has them all.
        now=$(date +%s)
        if [ $((now - last_print)) -ge 60 ]; then
            grep 'elapsed:' "$log" | tail -n 1
            last_print=$now
        fi
        seen=$(latest_count "$log")
        if [ -n "$seen" ] && [ "$seen" != "$last_seen" ]; then
            last_seen=$seen
            last_change=$(date +%s)
        elif [ $(($(date +%s) - last_change)) -ge "$plateau" ]; then
            cut=1
            # Interrupt the test binary (go test's child), not just go
            # itself: cmd/go does not forward SIGINT to the test binary.
            # The fuzz coordinator catches it and shuts down cleanly.
            pkill -INT -P "$pid" 2>/dev/null
            kill -INT "$pid" 2>/dev/null
            for _ in 1 2 3 4 5 6; do
                kill -0 "$pid" 2>/dev/null || break
                sleep 5
            done
            pkill -KILL -P "$pid" 2>/dev/null
            kill -KILL "$pid" 2>/dev/null
            break
        fi
    done
    wait "$pid"
    status=$?

    if [ -n "$cut" ]; then
        # An interrupted run exits nonzero without having failed; an actual
        # failing input leaves a "--- FAIL" marker in the log.
        if grep -q -- '--- FAIL' "$log"; then status=1; else status=0; fi
        echo "plateaued: no new coverage for ${plateau}s, returning the rest of the budget"
    fi
    if [ "$status" -eq 0 ]; then
        grep 'elapsed:' "$log" | tail -n 1
    else
        failed+=("$t")
        echo "FAILED — full log in $log"
        tail -n 20 "$log"
    fi
done

echo
if [ ${#failed[@]} -gt 0 ]; then
    echo "failures: ${failed[*]}"
    echo "crashing inputs were saved under testdata/fuzz/ and will replay on every 'go test' run"
    exit 1
fi
echo "all $count targets completed without failures"
