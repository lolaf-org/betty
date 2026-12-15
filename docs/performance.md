# Performance

Two sets of measurements: betty against other network libraries over loopback, and betty's
[select strategies](select-strategies.md) over a real network. To reach these figures in your application, see
[Tuning for latency](tuning-for-latency.md).

**They come from our machines.** Both benchmarks depend on the number of cores, the network card and the kernel, so run
them
on your own hardware before relying on them: [how to run them](../benchmarks/README.md).

## Against other libraries

JMH, run of 2026-09-12: JDK 21, one fork, one thread, 16-byte messages over loopback to a plain blocking echo server.
*Alloc*
is what one operation allocates, and `±` is JMH's 99.9 % confidence interval. These figures used the JDK's `poll`
selector; with
`epoll`, the default on Linux, the round trips were the same within the error bars.

Betty runs in two configurations: `STOCK`, its defaults, and `BUSY_SPIN`, with a busy spinning IO thread pinned to a
core.
`NIOBlockingBusySpin` and `NIONonBlockingBusySpin` are small clients written by hand on the JDK alone: what a library
must
come close to.

### Round trip

One message out, then wait for its answer. Lower is better.

| Client                      | Settings        |            µs/op | Alloc (B/op) |
|-----------------------------|-----------------|-----------------:|-------------:|
| `aeron`                     | `BUSY_SPIN`     |      6.86 ± 2.60 |       534.10 |
| **`betty`**                 | **`BUSY_SPIN`** |  **8.72 ± 0.57** |    **0.070** |
| `NIONonBlockingBusySpin`    | `BUSY_SPIN`     |      8.73 ± 1.13 |        0.008 |
| `NIOBlockingBusySpin`       | `BUSY_SPIN`     |     10.93 ± 0.30 |        0.010 |
| **`betty`**                 | **`STOCK`**     | **11.63 ± 0.32** |    **0.094** |
| `netty`                     | `STOCK`         |     11.93 ± 1.10 |       429.89 |
| `asynchronousSocketChannel` | `STOCK`         |    13.09 ± 12.07 |       165.57 |
| `mina`                      | `STOCK`         |     13.64 ± 1.08 |       632.02 |
| `jetty`                     | `STOCK`         |    22.71 ± 28.83 |       330.73 |
| `aeron`                     | `STOCK`         |   191.59 ± 39.32 |        0.880 |

### Throughput

1024 messages answered as a batch, counted per message. Higher is better.

| Client                   | Settings        | Million messages/s | Alloc (B/op) |
|--------------------------|-----------------|-------------------:|-------------:|
| **`betty`**              | **`BUSY_SPIN`** |   **25.63 ± 0.44** |  **0.00032** |
| `NIOBlockingBusySpin`    | `BUSY_SPIN`     |       25.00 ± 0.17 |      0.00004 |
| **`betty`**              | **`STOCK`**     |   **24.99 ± 0.25** |  **0.00032** |
| `NIONonBlockingBusySpin` | `BUSY_SPIN`     |       24.72 ± 0.44 |      0.00004 |
| `netty`                  | `STOCK`         |       22.00 ± 4.54 |         0.84 |
| `aeron`                  | `BUSY_SPIN`     |       18.06 ± 5.65 |         4.33 |
| `jetty`                  | `STOCK`         |      13.13 ± 11.91 |         0.80 |
| `aeron`                  | `STOCK`         |        4.82 ± 1.21 |      0.00096 |
| `mina`                   | `STOCK`         |       3.70 ± 15.23 |        33.69 |

`asynchronousSocketChannel` produced no throughput result in this run.

### What they show

- **Betty costs no measurable latency over a selector loop written by hand**: 8.72 µs against 8.73. On throughput it is
  nominally ahead, by less than the error bars.
- **Allocation is the clear difference.** Less than a tenth of a byte per round trip, against 165 to 632 bytes for
  Netty,
  Mina, Jetty and the JDK's asynchronous channels. The hot path allocates nothing; the fraction is one rare allocation
  averaged over the run.
- **Against Netty at default settings the latencies overlap.** Betty is ahead once its IO thread spins, which Netty's
  NIO
  transport does not offer.
- **Aeron is nominally the fastest on latency**, but with an error bar that overlaps betty's, and it uses a protocol of
  its
  own rather than TCP: see [Compared to other I/O libraries](comparisons.md#aeron). Betty is ahead of it on throughput.
- **Several results are too noisy to rank**: Jetty in both tables, Mina on throughput and `asynchronousSocketChannel`
  have
  error bars about as wide as their scores.

The raw results of every run are in [`benchmarks/results`](../benchmarks/results); drop a file
on <https://jmh.morethan.io/>
to read it.

### One order across threads

`IOSettings.orderedWrites` queues the answers that a listener sends from the IO thread, instead of writing them at once.
On
the same benchmark that cost 7.3 % of round trip latency in `STOCK` and 3.4 % in `BUSY_SPIN`, and nothing measurable on
throughput. See [the order of messages](threading-model.md#the-order-of-messages).

## The select strategies over a real network

Measured with the [two-host benchmark](../benchmarks/README.md#the-two-host-latency-benchmark): a client and a
betty echo server on two Linux hosts joined by a switch, Java 21, kernel 7.0. The server has a 5 GHz CPU and a network
card with 4 receive queues, and ran 4 IO threads. The raw results are the `busy-poll` files of
[`benchmarks/results`](../benchmarks/results).

Each of 32 connections sends a 64-byte message, waits for the answer and sends the next. Every figure is the median of 3
runs. Latencies are round trips in µs, measured by the client.

### As fast as possible

| Strategy                 | Balancer                                        | Messages/s |     p50 |     p99 |   p99.9 | CPU per message (µs) |
|--------------------------|-------------------------------------------------|-----------:|--------:|--------:|--------:|---------------------:|
| `WakeupSelectStrategy`   | Default                                         |       230k |     137 |     205 |     233 |                  5.2 |
|                          | `NapIdLoadBalancer`                             |       226k |     143 |     204 |     229 |                  5.2 |
|                          | `NapIdLoadBalancer`, pinning                    |       231k |     140 |     204 |     230 |                  5.0 |
| Busy spinning            | Default                                         |       236k |     135 |     202 |     230 |                 18.9 |
|                          | Default, pinned by hand to the interrupts' CPUs |       239k |     130 |     201 |     230 |                 16.7 |
|                          | `NapIdLoadBalancer`                             |       231k |     142 |     201 |     227 |                 19.5 |
|                          | `NapIdLoadBalancer`, pinning                    |       237k |     133 |     199 |     226 |                 17.0 |
| `BusyPollSelectStrategy` | Default                                         |       264k |     117 |     191 |     219 |                 16.5 |
|                          | **`NapIdLoadBalancer`**                         |   **300k** | **104** | **167** | **198** |                 13.6 |
|                          | `NapIdLoadBalancer`, pinning                    |       295k |     106 |     169 |     197 |                 13.9 |

### One message per millisecond and connection

About 32,000 messages/s in total. The balancer and pinning made almost no difference to the first two.

| Strategy                 | Balancer                |     p50 |     p99 |   p99.9 |
|--------------------------|-------------------------|--------:|--------:|--------:|
| `WakeupSelectStrategy`   | Default                 |     126 |     191 |     209 |
| Busy spinning            | Default                 |     124 |     190 |     207 |
| `BusyPollSelectStrategy` | Default                 |     116 |     177 |     200 |
|                          | **`NapIdLoadBalancer`** | **112** | **167** | **185** |

The spinning and busy polling threads each used a whole core here, `WakeupSelectStrategy` about 3 % of one.

### What they show

- **`BusyPollSelectStrategy` with `NapIdLoadBalancer` was the fastest**: 25 % more messages per second than the best
  busy
  spinning, with a p50 lower by 26 µs and a p99 by 33 µs. It used no more CPU.
- **Busy spinning gained little over a real network.** It saves the wakeup of the thread, but not the interrupt. Over
  loopback, where there is no interrupt, it is worth more.
- **Pinning the threads gained little too.** It recovers most of the few µs that `NapIdLoadBalancer` costs the first two
  strategies, which brings them about level with the default balancer. Busy polling was about 2 % slower with it. See
  [when to pin](load-balancing.md#when-to-pin).

### Less favourable cases

p50 and p99 as fast as possible, in µs:

| Case                                 | Busy spinning, default balancer | Busy polling, default balancer | Busy polling, `NapIdLoadBalancer` |
|--------------------------------------|--------------------------------:|-------------------------------:|----------------------------------:|
| All connections on 2 of the 4 queues |                       148 / 212 |                      109 / 185 |                         111 / 161 |
| 2 IO threads for 4 queues            |                       139 / 205 |                      126 / 197 |                         123 / 195 |
| 4 connections                        |                       115 / 176 |                      115 / 178 |                         117 / 126 |

- With all connections on 2 queues, `NapIdLoadBalancer` leaves 2 of the 4 threads without sessions. It still answered as
  many
  messages as the default balancer, for about half the CPU and with a lower p99, and both beat busy spinning.
- With 4 connections the p50s are level as fast as possible. `NapIdLoadBalancer` had the lowest p99, but that of the
  default
  balancer also came down to about 125 µs in some runs. At one message per millisecond busy polling was ahead, with a
  p50 of
  93 µs against 106.

## How the latency is reached

- **Nothing is allocated per message.** Buffers come from a pool and are sent without a copy to another buffer: see
  [Buffers](buffers.md).
- **An answer sent from `onRead` goes straight to the socket**, without a queue:
  see [Threading model](threading-model.md).
- **The threads waiting for the network can be tuned**, from blocking to kernel busy polling: see
  [Select strategies](select-strategies.md).
- **The JDK's selector is optimized** so that a pass over the ready sockets allocates nothing either, with the
  [JVM options](tuning-for-latency.md#1-jvm-options) it needs.
