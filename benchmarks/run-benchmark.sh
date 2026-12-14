DATE=$(date +%Y-%m-%d)
if [ -n "$JAVA_HOME" ]; then
  JAVA="$JAVA_HOME/bin/java"
else
  JAVA="java"
fi
RTT_CPUS="${BENCHMARK_RTT_CPUS:-6-11,18-23}"
for BENCHMARK in ClientRTTBenchmark ClientThroughputBenchmark; do
  taskset -c "$RTT_CPUS" "$JAVA" -jar target/benchmarks.jar -rf json -prof gc "$BENCHMARK"
  mv jmh-result.json "results/jmh-result-${BENCHMARK}-${DATE}.json"
done
