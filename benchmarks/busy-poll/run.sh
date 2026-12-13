#!/usr/bin/env bash
# Compares the server modes of BusyPollServer across two hosts. Run it without sudo on the client host. Every setting
# below can be overridden from the environment.
set -euo pipefail
cd "$(dirname "$0")/.."

SERVER_SSH=${SERVER_SSH:?set it to the ssh name of the server host}
SERVER_ADDRESS=${SERVER_ADDRESS:?set it to the address of the server host on the network to measure}
PORT=${PORT:-9097}
IO_THREADS=${IO_THREADS:-4}
CLIENT_NIC=${CLIENT_NIC:-eno0}
CLIENT_CORES=${CLIENT_CORES:-2,4}
CONNECTIONS=${CONNECTIONS:-32}
# the server's network card picks a connection's queue from its ports: fixed ones repeat the same spread over the queues
LOCAL_PORTS=${LOCAL_PORTS:--}
# <SPIN|WAKEUP|BUSY_POLL>:<DEFAULT|NAPI_ID|NAPI_ID_PINNING>:<one core per IO thread, or - to leave them unpinned>
CONFIGS=${CONFIGS:-SPIN:DEFAULT:- SPIN:NAPI_ID_PINNING:- BUSY_POLL:DEFAULT:- BUSY_POLL:NAPI_ID:-}
GAPS_MICROS=${GAPS_MICROS:-0 1000}
BUSY_POLL_MICROS=${BUSY_POLL_MICROS:-50000}
REPEATS=${REPEATS:-3}
WARMUP_SECONDS=${WARMUP_SECONDS:-7}
MEASURE_SECONDS=${MEASURE_SECONDS:-11}

JAR=target/benchmarks.jar
STATE=/run/betty-busy-poll.state
RESULTS=${RESULTS:-results/busy-poll-$(date +%Y-%m-%d-%H%M).csv}
JAVA_OPTIONS="-Xms512m -Xmx512m -XX:-RestrictContended -XX:ContendedPaddingWidth=64
    -Dorg.slf4j.simpleLogger.defaultLogLevel=warn
    --add-opens java.base/sun.nio.ch=ALL-UNNAMED --add-opens java.base/jdk.internal.misc=ALL-UNNAMED"
PACKAGE=org.lolaf.betty.benchmarks.busypoll

fail() { echo "$*" >&2; exit 1; }
on_server() { ssh -T -o BatchMode=yes "$SERVER_SSH" "$@"; }

[ -f "$JAR" ] || fail "build first: ./mvnw -pl benchmarks -am package -DskipTests"
ip route get "$SERVER_ADDRESS" | grep -q "dev $CLIENT_NIC " || fail "$SERVER_ADDRESS is not reached through $CLIENT_NIC"
[ -e "$STATE" ] || echo "note: host-setup.sh is not applied on this host" >&2
on_server "test -e $STATE" || echo "note: host-setup.sh is not applied on $SERVER_SSH" >&2

local_dir=$(mktemp -d)
remote_dir=$(on_server 'mktemp -d')
server_pid=
cleanup() {
    [ -z "$server_pid" ] || kill "$server_pid" 2>/dev/null || true
    rm -rf "$local_dir"
    on_server "rm -rf '$remote_dir'" || true
}
trap cleanup EXIT
scp -q -o BatchMode=yes "$JAR" "$SERVER_SSH:$remote_dir/benchmarks.jar"

run_once() {
    local mode=$1 balancer=$2 cores=$3 gap=$4 repeat=$5 log="$local_dir/server.log" latencies counters
    local limit=$((WARMUP_SECONDS + MEASURE_SECONDS + 30))
    : > "$log"
    on_server "timeout $limit java $(echo $JAVA_OPTIONS) -cp $remote_dir/benchmarks.jar $PACKAGE.BusyPollServer \
        $SERVER_ADDRESS $PORT $mode $balancer $BUSY_POLL_MICROS $IO_THREADS ${cores//+/,} $((WARMUP_SECONDS + 1)) $((MEASURE_SECONDS - 1))" > "$log" 2>&1 &
    server_pid=$!
    until grep -q READY "$log"; do
        kill -0 "$server_pid" 2>/dev/null || { cat "$log" >&2; fail "server did not start"; }
        sleep 0.2
    done
    latencies=$(timeout "$limit" java $JAVA_OPTIONS -cp "$JAR" "$PACKAGE.BusyPollClient" \
        "$SERVER_ADDRESS" "$PORT" "$CONNECTIONS" "$gap" "$WARMUP_SECONDS" "$MEASURE_SECONDS" "$CLIENT_CORES" "$LOCAL_PORTS") || { cat "$log" >&2; fail "client failed"; }
    wait "$server_pid" || { cat "$log" >&2; fail "server failed"; }
    server_pid=
    counters=$(sed -n 's/^RESULT //p' "$log")
    grep WARN "$log" | grep -v FileDescriptorBoxingCheck >&2 || true
    echo "$gap,$mode,$balancer,$cores,$repeat,$latencies,$counters" | tee -a "$RESULTS"
}

mkdir -p "$(dirname "$RESULTS")"
echo "gap_us,mode,balancer,cores,repeat,messages_s,p10_us,p50_us,p90_us,p99_us,p999_us,max_us,server_messages_s,cpu_us_per_message,busy_polled_per_message,placement" | tee "$RESULTS"
for repeat in $(seq "$REPEATS"); do
    # in a new order each time, so that a slow drift of the network or the hosts does not favour one
    for run in $(for gap in $GAPS_MICROS; do for config in $CONFIGS; do echo "$gap:$config"; done; done | shuf); do
        IFS=: read -r gap mode balancer cores <<< "$run"
        run_once "$mode" "$balancer" "${cores//,/+}" "$gap" "$repeat"
    done
done

echo
{ head -1 "$RESULTS"; tail -n +2 "$RESULTS" | sort -t, -k1,1n -k2,4 -k5,5n; } | column -s, -t
echo "saved to benchmarks/$RESULTS"
