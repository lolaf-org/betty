# Tuning for latency

What to change to lower the latency of your application, the most useful first. Change one thing at a time and measure, with
your own traffic, on the machine that will run it.

## 1. JVM options

```text
-XX:-RestrictContended -XX:ContendedPaddingWidth=64
-XX:AutoBoxCacheMax=65536
--add-opens java.base/jdk.internal.misc=ALL-UNNAMED
--add-opens java.base/sun.nio.ch=ALL-UNNAMED
--enable-native-access=ALL-UNNAMED
```

| Option | What it does |
|---|---|
| `-XX:-RestrictContended`, `-XX:ContendedPaddingWidth` | Keeps the two ends of each queue on separate cache lines. Use the size of your CPU's cache line |
| `--add-opens java.base/jdk.internal.misc` | Lets betty optimize the JDK's selector, so that looking at the ready sockets allocates nothing |
| `-XX:AutoBoxCacheMax` | The JDK's selector looks up each ready socket by its file descriptor as an `Integer`, which is garbage above 127. Set it above the highest descriptor your process will use, not to the system's limit when that one is huge: every `Integer` is created at startup |
| `--add-opens java.base/sun.nio.ch` | Needed by `BusyPollSelectStrategy` only |
| `--enable-native-access` | Avoids a warning on recent JDKs when betty calls the C library, for busy polling and thread pinning. JDK 16 and older refuse to start with it |

Betty says so in its log when one of the first three is missing and useful.

## 2. The select strategy

This is the largest choice, and it costs CPU: see [Select strategies](select-strategies.md) for what each one needs, and
[what we measured](performance.md#the-select-strategies-over-a-real-network).

- Over a real network, `BusyPollSelectStrategy` with `NapIdLoadBalancer`.
- Over loopback, `IdleStrategySelectStrategy` with `BusySpinIdleStrategy`.

Have fewer IO threads that hold a core than cores. Two of them on one core delay each other by far more than they save.

## 3. Your listener

A callback delays every session of its IO thread, so this often matters more than anything below.

- Answer from `onRead` when you can: the message goes to the socket without a queue.
- Do not allocate, log or wait there. [Slow work](threading-model.md#doing-slow-work) goes to another thread.
- Give the sessions that matter most threads of their own, with a second group or `DedicatedIOWorkerLoadBalancer`.

## 4. Buffers and queues

Size the [buffer pool](buffers.md#sizing-the-pool) so that its statistics show no miss, and `tasksRingBufferSize` for the
largest burst of messages your threads send.

## 5. Socket options

```java
IOSettings.builder()
        .socketOptions(Map.of(StandardSocketOptions.TCP_NODELAY, true))
        .build();
```

`TCP_NODELAY` stops TCP from holding back a small message while an earlier one has not been acknowledged. Betty leaves it as
the system has it, which is off, so set it on both sides when latency matters.

## 6. The machine

- **CPU frequency**: the `performance` governor avoids the time a core needs to speed up.
- **Idle states**: a core in deep sleep takes a while to wake up, which a blocking IO thread pays for at each message when
  there is little traffic. A thread that spins or polls keeps its core awake.
- **Interrupts**: give each queue of the network card a CPU of its own, and keep other busy threads off it.
- **Placement**: with `WakeupSelectStrategy` or busy spinning, keep the IO threads on cores that share a cache with the
  interrupts' CPUs. `NapIdLoadBalancer` can pin them there, which gains little and does not suit `BusyPollSelectStrategy`: see
  [when to pin](load-balancing.md#when-to-pin).

[`host-setup.sh`](../benchmarks/busy-poll/host-setup.sh) applies the idle states and interrupts for a benchmark, and puts
everything back afterwards. Read it as an example rather than as a setup for production.

## Measuring

- **Look at p99 and beyond, not only at the median.** Most mistakes show there first.
- **Measure from the other host.** A server cannot see the time a message spends before it is read.
- **Repeat each configuration**, in a mixed order, and compare the spread of the runs with the difference you found.
- [Statistics](statistics.md) show where the time goes inside your process.
