# betty-benchmarks

JMH comparisons of betty against the network stacks it competes with, plus two hand-written NIO clients as a floor.
**Not published** — the module depends on Aeron, Netty, Jetty and Mina, and a published pom is a dependency
contract that would advertise six competing network stacks.

## What is measured

Both benchmarks talk to `BenchmarkServer`, a plain blocking-socket echo server on `localhost:9000` exchanging
16-byte packets, so what is compared is the client stack and nothing else.

| Benchmark | Mode | What one operation is |
|---|---|---|
| `ClientRTTBenchmark` | `AverageTime`, microseconds | send one message, wait for the ack — round-trip latency |
| `ClientThroughputBenchmark` | `Throughput`, with `@OperationsPerInvocation` | 1024 messages of 16 bytes, acked as a batch |
| `BackPressureBenchmark` | `AverageTime`, milliseconds | 4 MB handed to a session whose peer has stopped reading, timed until the last byte reaches the socket |

Eight clients run in each: `betty`, `netty`, `aeron`, `mina`, `jetty`, `asynchronousSocketChannel`, and
`NIOBlockingBusySpin` / `NIONonBlockingBusySpin` — the last two being what the JDK gives you with no library at
all, which is the number betty has to beat to be worth using.

## The parameter matrix, and why a run can fail by design

Every client is parameterised twice, in `AbstractClientBenchmark`:

- `clientSettings` — `STOCK` or `LOW_LATENCY` (busy-spinning selector, pinned IO thread)
- `clientSelectorSettings` — `JDK_STOCK` or `JDK_EPOLL`, set through `java.nio.channels.spi.SelectorProvider`

**Not every client supports every combination, and an unsupported one throws in `@Setup` rather than being
skipped.** Only betty is written for all of them:

| Client | Supported |
|---|---|
| `betty` | every combination |
| `netty`, `mina`, `jetty`, `asynchronousSocketChannel` | `STOCK` only — Netty states its NIO transport does not support a busy-spin selector |
| `NIOBlockingBusySpin` | `LOW_LATENCY` only |
| `aeron` | `JDK_STOCK` only; it does not go through a JDK selector at all |

So run one benchmark and one parameter set at a time (`-p clientSettings=STOCK`) rather than the whole jar, unless
errors in the log for the combinations that cannot exist are acceptable.

## The back-pressure benchmark

`BackPressureBenchmark` is not part of the comparison above and runs betty only. It exists because the other two
never take the path it measures: `BenchmarkServer` drains as fast as it is fed, so its socket never refuses a byte.
Instrumenting a throughput run showed exactly one `socket.write` call per message and **zero** zero-length writes, so
nothing about how a refused write is handled can be measured there.

`SlowConsumerServer` pauses 20 µs between 8 KB reads with a 32 KB receive buffer, which closes the window often
enough that the writer sees partial and zero-length writes throughout the run. One invocation hands the session 4 MB
and waits on `waitForAllMessagesSent`, so the score is the time to push a payload through a socket that keeps saying
no.

The consumer sets the floor, and what is worth reading is how much the writer adds to it — which is why the run is
parameterised over `clientSettings` and not over the selector provider. A busy-spun selector notices the window
reopening on its next pass; a blocking one has to be woken, so `STOCK` is where the cost of deferring a refused write
shows up and `LOW_LATENCY` is where it mostly does not.

```bash
java -jar target/benchmarks.jar -rf json -prof gc BackPressureBenchmark
```

Run it before and after any change to `writeToSocket`, `continueWriteToSocket` or the write cycle around them.

It needs more than the default single fork to say anything: at `-f 1 -i 3` one run came back 41.3 ± 26.4 ms, and at
`-f 2 -i 5` the same build gave 40.4 ± 0.62 ms `STOCK` and 39.5 ± 0.39 ms `LOW_LATENCY`. So it resolves a couple of
percent and no better — enough for a change that alters how often the writer waits for the selector, not for one that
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

## Measuring `orderedWrites`

`BettyClient` answers reads from the IO thread, so `IOSettings.orderedWrites` decides whether each answer is a socket
write or a ring round trip, and both benchmarks sit on that path. It is a `@Param` on `BettyClient` alone, fixed to
`false` so the tables above are unaffected; pass both values to compare:

```bash
java -jar target/benchmarks.jar -f 2 -p orderedWrites=false,true ClientRTTBenchmark.betty
```

On the run of this repository's own machine it cost 7.31 % of round-trip latency in `STOCK` and 3.35 % in
`LOW_LATENCY` - the gap between them being the selector wakeup a busy-spun group does not pay - and nothing outside
the error bars on throughput, where 1024 messages leave in about two socket writes either way.

## Core affinity

The JMH thread and betty's IO thread are pinned to cores derived from
`availableProcessors()`, so **results depend on the machine's core count and hyper-threading layout** and two
machines are not comparable. Aeron overrides this and runs unpinned: pinning the JMH thread destroys its
throughput, and why is not understood.

Each fork runs with `-Xms8g -Xmx8g` and the two `--add-opens` betty needs; those are in the `@Fork` annotations,
not in the surefire argLine, because nothing here runs under surefire.

## Running them

```bash
./mvnw -T1C clean install          # from the repository root
./run-benchmark.sh                 # from this directory
```

`run-benchmark.sh` runs each benchmark class in turn under `$JAVA_HOME/bin/java` when one is set, with the GC
profiler on, and files each JSON as `results/jmh-result-<Benchmark>-<date>.json` — the same script ringos uses, so
a result from either repository is named the same way. To run one on its own:

```bash
java -jar target/benchmarks.jar -rf json -prof gc ClientRTTBenchmark -p clientSettings=STOCK
```

Drop the JSON on <https://jmh.morethan.io/> to read it.

`results/` holds the runs of 2026-09-10, 2026-09-11 and 2026-09-12, one JSON per benchmark class per run. The tables
below are read off the 2026-09-12 pair.

## Results

From the run of 2026-09-12 — JMH 1.37, JDK 21.0.12.1 (Zulu), one fork, one thread, 10 s iterations (two warmup for
`ClientRTTBenchmark`, three for `ClientThroughputBenchmark`, three measured in both), `-Xms8g -Xmx8g`, against
`BenchmarkServer` over loopback with 16-byte packets. `±` is JMH's 99.9 % confidence interval and *Alloc* is
`gc.alloc.rate.norm`.

**These are one machine and one fork,** so treat them as an illustration rather than as a specification. Both
benchmarks pin threads to cores derived from `availableProcessors()`, so the numbers move with core count and
hyper-threading layout and two machines are not comparable — the comparison worth having is one you ran yourself, on
your own hardware, today. Both tables use the `JDK_STOCK` selector provider, which costs one row this time: betty's
`STOCK` throughput came in at 24.99 ± 0.25 Mops/s on `JDK_STOCK` against 24.11 ± 0.68 on `JDK_EPOLL`, intervals that
meet over about 0.05 Mops/s rather than one containing the other. That is the same row that was far apart in the
2026-09-10 run and together in the 2026-09-11 one, which is the reading worth having: it is the row this setup
resolves least well, not a provider that is slower. Every other pair still has its `JDK_EPOLL` score inside the
`JDK_STOCK` interval, two of them only just.

### Round-trip latency — `ClientRTTBenchmark`

One message out, wait for the ack. Lower is better.

| Client | Settings | µs/op | Alloc (B/op) |
|---|---|---:|---:|
| `aeron` | `LOW_LATENCY` | 6.86 ± 2.60 | 534.10 |
| **`betty`** | **`LOW_LATENCY`** | **8.72 ± 0.57** | **0.070** |
| `NIONonBlockingBusySpin` | `LOW_LATENCY` | 8.73 ± 1.13 | 0.008 |
| `NIOBlockingBusySpin` | `LOW_LATENCY` | 10.93 ± 0.30 | 0.010 |
| **`betty`** | **`STOCK`** | **11.63 ± 0.32** | **0.094** |
| `netty` | `STOCK` | 11.93 ± 1.10 | 429.89 |
| `asynchronousSocketChannel` | `STOCK` | 13.09 ± 12.07 | 165.57 |
| `mina` | `STOCK` | 13.64 ± 1.08 | 632.02 |
| `jetty` | `STOCK` | 22.71 ± 28.83 | 330.73 |
| `aeron` | `STOCK` | 191.59 ± 39.32 | 0.880 |

### Throughput — `ClientThroughputBenchmark`

1024 messages of 16 bytes acked as a batch, scored per message. Higher is better.

| Client | Settings | Mops/s | Alloc (B/op) |
|---|---|---:|---:|
| **`betty`** | **`LOW_LATENCY`** | **25.63 ± 0.44** | **0.00032** |
| `NIOBlockingBusySpin` | `LOW_LATENCY` | 25.00 ± 0.17 | 0.00004 |
| **`betty`** | **`STOCK`** | **24.99 ± 0.25** | **0.00032** |
| `NIONonBlockingBusySpin` | `LOW_LATENCY` | 24.72 ± 0.44 | 0.00004 |
| `netty` | `STOCK` | 22.00 ± 4.54 | 0.84 |
| `aeron` | `LOW_LATENCY` | 18.06 ± 5.65 | 4.33 |
| `jetty` | `STOCK` | 13.13 ± 11.91 | 0.80 |
| `aeron` | `STOCK` | 4.82 ± 1.21 | 0.00096 |
| `mina` | `STOCK` | 3.70 ± 15.23 | 33.69 |

`asynchronousSocketChannel` is absent from the throughput table because this run produced no throughput row for it at
all, in either provider, and only a `JDK_STOCK` row on round-trip. The 2026-09-10 run failed on it the other way
round — a `JDK_EPOLL` round-trip row and no throughput row — and only 2026-09-11 measured its whole matrix. Two runs
in three is the client's own flakiness under this harness rather than a result about it.

### Reading them

- **The floor is the number that matters.** In `LOW_LATENCY` betty's round-trip is 8.72 µs against a hand-rolled
  busy-spinning NIO client's 8.73 — betty nominally ahead, by far less than either interval, so this run separates
  them no better than the last one did in the other direction. On throughput betty leads both hand-rolled clients,
  25.63 against 25.00 and 24.72, but by less than the intervals overlap. Either way the cost of using the library
  instead of writing the selector loop yourself is at or below what the run can resolve.
- **Aeron is the only client nominally ahead on latency, and this run cannot show it.** 6.86 µs against betty's 8.72,
  but at ± 2.60 against betty's ± 0.57 the two overlap across most of Aeron's interval — the 2026-09-11 run, at
  ± 0.67, did separate them. It pays 534 B/op and a core for that lead, and in `STOCK` it goes to 192 µs. Betty is
  ahead of it on throughput in both configurations, by 7.6 Mops/s in `LOW_LATENCY` and fivefold in `STOCK`. Aeron also
  runs unpinned here — pinning the JMH thread destroys its throughput, for reasons nobody has got to the bottom of.
- **Allocation is the unambiguous win.** Betty stays at 0.094 B/op on round-trip and 0.00032 B/op per message on
  throughput, against 165–632 B/op on round-trip for Netty, Jetty, Mina and the JDK's async API, and 0.80–33.7 B/op
  per message for the three of those that produced a throughput row. The sub-byte figures are JMH averaging away one
  rare allocation, not a fractional object: the hot path allocates nothing. Betty's figures are also the ones that
  barely move between runs — 0.073, 0.074 then 0.070 B/op on `LOW_LATENCY` round-trip, and 0.0003 per message on
  throughput in all three — while Jetty's round-trip allocation went 342 to 420 to 331, which is what allocating on
  the hot path looks like from one run to the next.
- **The JDK's own async API is not the cheap way to get out of writing a selector loop.**
  `asynchronousSocketChannel` is a microsecond and a half behind betty's `STOCK` round-trip, with an interval wide
  enough that the gap could be several either way, and allocates 166 B/op doing it — which is what the pooled-buffer
  machinery exists to avoid.
- **`STOCK` is close behind `LOW_LATENCY` on throughput, not on latency.** Betty gives up 0.6 Mops/s by not
  busy-spinning but 2.9 µs of round-trip, which is the trade the select strategies exist to let you make.
