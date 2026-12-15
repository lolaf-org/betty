# betty-benchmarks

JMH comparisons of betty against the network stacks it competes with, plus two hand-written NIO clients as a floor.
**Not published**: the module depends on Aeron, Netty, Jetty and Mina, and a published pom is a dependency
contract that would advertise six competing network stacks.

## What is measured

Both benchmarks talk to `BenchmarkServer`, a plain blocking-socket echo server on `localhost:9000` exchanging
16-byte packets, so what is compared is the client stack and nothing else.

| Benchmark | Mode | What one operation is |
|---|---|---|
| `ClientRTTBenchmark` | `AverageTime`, microseconds | send one message, wait for the ack: round-trip latency |
| `ClientThroughputBenchmark` | `Throughput`, with `@OperationsPerInvocation` | 1024 messages of 16 bytes, acked as a batch |
| `BackPressureBenchmark` | `AverageTime`, milliseconds | 4 MB handed to a session whose peer has stopped reading, timed until the last byte reaches the socket |
| `ExternalThreadSendBenchmark` | `AverageTime`, nanoseconds | one message of 16 bytes queued by a thread other than the IO thread |

Eight clients run in each of the first two: `betty`, `netty`, `aeron`, `mina`, `jetty`, `asynchronousSocketChannel`, and
`NIOBlockingBusySpin` / `NIONonBlockingBusySpin`, the last two being what the JDK gives you with no library at
all, which is the number betty has to beat to be worth using.

## The client settings, and why a run can fail by design

Every client takes one parameter, `clientSettings`, declared in `AbstractClientBenchmark`: `STOCK`, `BUSY_SPIN` (busy-spinning
selector, pinned IO thread) or `BUSY_POLL` (`BusyPollSelectStrategy`, betty only). The selector is the JDK's default, `epoll`
on Linux.

**Over loopback `BUSY_POLL` can only match `STOCK`**: there is no network card to poll. Here it checks that the strategy costs
nothing when it cannot help; [the two-host benchmark](#the-two-host-latency-benchmark) measures what it gains.

**Not every client supports every setting, and an unsupported one throws in `@Setup` rather than being
skipped.** Only betty is written for all of them:

| Client | Supported |
|---|---|
| `betty` | every setting |
| `netty`, `mina`, `jetty`, `asynchronousSocketChannel` | `STOCK` only: Netty states its NIO transport does not support a busy-spin selector |
| `NIOBlockingBusySpin` | `BUSY_SPIN` only |
| `aeron` | `STOCK` and `BUSY_SPIN`; it does not go through a JDK selector at all |

So run one benchmark and one setting at a time (`-p clientSettings=STOCK`) rather than the whole jar, unless
errors in the log for the unsupported settings are acceptable.

## The back-pressure benchmark

`BackPressureBenchmark` is not part of the comparison above and runs betty only. It exists because the other two
never take the path it measures: `BenchmarkServer` drains as fast as it is fed, so its socket never refuses a byte.
Instrumenting a throughput run showed exactly one `socket.write` call per message and **zero** zero-length writes, so
nothing about how a refused write is handled can be measured there.

`SlowConsumerServer` pauses 20 µs between 8 KB reads with a 32 KB receive buffer, which closes the window often
enough that the writer sees partial and zero-length writes throughout the run. One invocation hands the session 4 MB
and waits on `waitForAllMessagesSent`, so the score is the time to push a payload through a socket that keeps saying
no.

The consumer sets the floor, and what is worth reading is how much the writer adds to it, which is why the run is
parameterised over `clientSettings` and not over the selector provider. A busy-spun selector notices the window
reopening on its next pass; a blocking one has to be woken, so `STOCK` is where the cost of deferring a refused write
shows up and `BUSY_SPIN` is where it mostly does not.

```bash
java -jar target/benchmarks.jar -rf json -prof gc BackPressureBenchmark
```

Run it before and after any change to `writeToSocket`, `continueWriteToSocket` or the write cycle around them.

It needs more than the default single fork to say anything: at `-f 1 -i 3` one run came back 41.3 ± 26.4 ms, and at
`-f 2 -i 5` the same build gave 40.4 ± 0.62 ms `STOCK` and 39.5 ± 0.39 ms `BUSY_SPIN`. So it resolves a couple of
percent and no better: enough for a change that alters how often the writer waits for the selector, not for one that
shaves instructions off the write path.

## The two-host latency benchmark

The `busypoll` package is not JMH and runs betty only. It measures round trips over a real network between two Linux
hosts, 32 connections with one message in flight each by default, for three ways a server's IO threads can wait:

| Mode | Select strategy |
|---|---|
| `SPIN` | `IdleStrategySelectStrategy` with `BusySpinIdleStrategy` |
| `WAKEUP` | `WakeupSelectStrategy` |
| `BUSY_POLL` | `BusyPollSelectStrategy` (Linux 6.9+) |

and three balancers: `DEFAULT`, `NAPI_ID` and `NAPI_ID_PINNING`, the one that pins the IO threads by itself. `CONFIGS`
lists the combinations to compare. This and the hosts, cores and rates are variables at the top of `run.sh`, which runs
from the client host. Each line of the result also says where every IO thread ran and which queues it served.

`LOCAL_PORTS` fixes the client's ports. The server's network card picks the queue of a connection from them, so fixed
ports give every run the same spread. Read the last column to see whether it is even.

```bash
./mvnw -pl benchmarks -am package -DskipTests
sudo benchmarks/busy-poll/host-setup.sh apply <nic> <irq cores>    # optional, on both hosts, undone by: restore
SERVER_SSH=<host> SERVER_ADDRESS=<address> benchmarks/busy-poll/run.sh
```

**Check the network before believing a difference.** Between the two hosts first used, the path added delays in steps of
25 to 30 µs, so 2 µs of extra work in the server could move the median by 28 µs. Percentiles that cluster at regular
distances are the sign of it. Compare the modes over loopback too, where only the software differs.

**Keep the client out of the way.** Put its network interrupts on one of its fastest cores, as `host-setup.sh` does, and check them
again after a reboot, which can move them. On a slower core, the client's own interrupt handling took that whole core and held
every mode to the same rate. Modes that all stop at the same p50 as fast as possible are the sign of it.

## Measuring `orderedWrites`

`BettyClient` answers reads from the IO thread, so `IOSettings.orderedWrites` decides whether each answer is a socket
write or a ring round trip, and both benchmarks sit on that path. It is a `@Param` on `BettyClient` alone, fixed to
`false` so the other results are unaffected; pass both values to compare:

```bash
java -jar target/benchmarks.jar -f 2 -p orderedWrites=false,true ClientRTTBenchmark.betty
```

On the run of this repository's own machine it cost 7.31 % of round-trip latency in `STOCK` and 3.35 % in
`BUSY_SPIN` - the gap between them being the selector wakeup a busy-spun group does not pay - and nothing outside
the error bars on throughput, where 1024 messages leave in about two socket writes either way.

## Comparing the ways to send

`IOWriter` has several `send` methods, each with its own code from the caller to the socket. Run these before and after any change
to them, to the session's queue or to the write cycle:

| Sent from | Benchmark | Choice |
|---|---|---|
| The IO thread, straight to the socket | `ClientRTTBenchmark.betty`, `ClientThroughputBenchmark.betty1k16Bytes` | `-p sendMethod=BUFFER,CALLBACK,BUILDER` |
| The IO thread, through the queue | the same two | and `-p orderedWrites=true` |
| Another thread | `ExternalThreadSendBenchmark` | one method for each |

`sendMethod` is `BUFFER` alone by default, as no other client has the choice. The `send` that returns a `CompletableFuture` is not
measured: it allocates one by contract. `ExternalThreadSendBenchmark` times the calling thread only, so its score for a builder
leaves out the buffer, borrowed and filled on the IO thread: compare a builder with itself, not with the two others.

```bash
CPUS=6-11,18-23
SHORT="-f 5 -wi 3 -w 2s -i 3 -r 2s -prof gc -rf json"
SEND="$SHORT -p clientSettings=BUSY_SPIN -p sendMethod=BUFFER,CALLBACK,BUILDER -p orderedWrites=false,true"
taskset -c $CPUS java -jar target/benchmarks.jar $SEND -rff rtt.json ClientRTTBenchmark.betty
taskset -c $CPUS java -jar target/benchmarks.jar $SEND -rff throughput.json ClientThroughputBenchmark.betty
taskset -c $CPUS java -jar target/benchmarks.jar $SHORT -rff external.json ExternalThreadSendBenchmark
```

About 20 minutes in all: the code is warm after a few seconds, so the time goes to forks rather than to long iterations. Only
`ExternalThreadSendBenchmark` also runs `STOCK`, as a send from the IO thread never wakes the selector.

## Core affinity

`run-benchmark.sh` keeps each run on one set of CPUs with `taskset`, the same as staffix's `benchmarks/run.sh`. Its default,
`6-11,18-23`, is one die of our machine with its hyper-threads: **set `BENCHMARK_RTT_CPUS` to the cores of one die of yours**,
at least six of them for Aeron's threads. Every thread of the run then stays on that die.

Within that set, the JMH thread is pinned to the last physical core and the IO thread to the one before it: 11 and 10 by
default. The second half of the CPUs is taken for the hyper-threads of the first. Without `taskset`, the set is the whole
machine. Aeron's media driver threads are pinned to the cores below, but its JMH thread is not: pinning it destroys its
throughput, and why is not understood.

Every client but Aeron is started from the IO thread's core, and a thread inherits the pinning of the one that starts it. So all
the threads of a client share that one core, including those of `mina`, `jetty` and `asynchronousSocketChannel`. In the results
up to 2026-11-14, these three shared the JMH thread's core instead, and `mina` ran without `TCP_NODELAY`, which the others set.

**Two machines are not comparable**, whatever the CPUs.

Each fork runs with `-Xms8g -Xmx8g` and the JVM options betty needs, one of which JDK 16 and older refuse
(`--enable-native-access`, in the two client comparisons); those are in the `@Fork` annotations,
not in the surefire argLine, because nothing here runs under surefire.

## Running them

```bash
./mvnw -T1C clean install          # from the repository root
./run-benchmark.sh                 # from this directory
```

`run-benchmark.sh` runs each benchmark class in turn on [the same CPUs](#core-affinity), under `$JAVA_HOME/bin/java` when one
is set, with the GC profiler on, and files each JSON as `results/jmh-result-<Benchmark>-<date>.json`, the same script ringos uses, so
a result from either repository is named the same way. To run one on its own:

```bash
taskset -c 6-11,18-23 java -jar target/benchmarks.jar -rf json -prof gc ClientRTTBenchmark -p clientSettings=STOCK
```

## Results

[Performance](../docs/performance.md) has the results and what they show. The raw JSON of each run is in [`results`](results):
drop a file on <https://jmh.morethan.io/> to read it. Files up to 2026-11-14 call `BUSY_SPIN` by its former name,
`LOW_LATENCY`, and have most clients twice: with the `poll` selector as `JDK_STOCK`, and with the default one as `JDK_EPOLL`.
