# Select strategies

A select strategy decides how an IO thread waits for something to do. It is the main choice between latency and CPU in
betty, and it is set per thread group, so one client or server can spend cores on the sessions that matter and block for
the rest.

## Which one to choose

| | `WakeupSelectStrategy` | `IdleStrategySelectStrategy` | `BusyPollSelectStrategy` |
|---|---|---|---|
| **How it waits** | The thread sleeps in the selector until a socket is ready | The thread never sleeps in the selector: it looks, then an idle strategy decides to spin, yield or park | The thread polls the network card itself, inside the kernel, and sleeps in the selector only after a while without a packet |
| **CPU** | Only what the traffic needs | A whole core with busy spinning, traffic or not; less with other idle strategies | A whole core under traffic, given back once it has been quiet for the busy poll time |
| **Latency over a network** | Good | Little better: each packet still comes by interrupt | The lowest, above all with many connections |
| **Latency over loopback** | Good | The lowest | As `WakeupSelectStrategy`: there is no network card to poll |
| **A send from another thread** | Wakes the selector, which costs a system call | Seen on the next pass, without a system call when spinning | Wakes the selector, which costs a system call |
| **Needs** | Nothing | Nothing | Linux 6.9, a network card whose driver supports it, one JVM option |

In short:

- **Start with the default.** It is enough for most applications and leaves the CPU free.
- **Over loopback, or when other threads send most of the messages**, use `IdleStrategySelectStrategy` with
  `BusySpinIdleStrategy` if you can give it a core per IO thread.
- **Over a real network with many connections**, use `BusyPollSelectStrategy` with
  [`NapIdLoadBalancer`](load-balancing.md#napidloadbalancer). It costs the same cores as busy spinning and was clearly faster in
  [our measurements](performance.md#the-select-strategies-over-a-real-network).

The gain depends on the network card, the kernel and the traffic, so measure on your own machines before choosing one that
holds a core.

## Setting it

```java
IOWorkersGroup ioWorkers = IOWorkersGroupSettings.builder()
        .id("orders")
        .ioThreadGroup(IOWorkersGroupSettings.IOThreadGroup.builder()
                .name("spinning")
                .ioThreadCount(2)
                .selectStrategy(new IdleStrategySelectStrategy(BusySpinIdleStrategy::getInstance))
                .build())
        .build()
        .newInstance();
```

Give the group to a builder with `ioWorkersGroup(ioWorkers)`. A group can hold several thread groups, each with a strategy
of its own, but its load balancer then spreads sessions over all of them. To choose which sessions get which strategy, use
a group per kind of session, or [a balancer of your own](load-balancing.md#writing-your-own).

## `WakeupSelectStrategy`

The default, with a timeout of 10 ms. The thread blocks in `Selector.select` until a socket is ready, the timeout passes or
another thread wakes it.

The timeout is not a latency: data and sends wake the thread at once. It only bounds how long the thread goes without its
periodic checks, such as TLS handshake timeouts.

## `IdleStrategySelectStrategy`

The thread calls `selectNow`, which never blocks, then asks a ringos `IdleStrategy` what to do, telling it how many sockets
were ready. The select strategy decides *whether* to block, the idle strategy *how hard to wait*.

It takes a supplier, such as `BackoffIdleStrategy::new`, and gives each IO thread its own instance, since an idle strategy
holds the state of one thread. Five of the six that ringos ships suit an IO thread:

| Idle strategy | Behaviour | Cost while idle |
|---|---|---|
| `BusySpinIdleStrategy` | One `Thread.onSpinWait()`. A ready socket is seen on the next pass, tens of nanoseconds later: the main reason to choose this select strategy | A whole core, traffic or not |
| `YieldingIdleStrategy` | One `Thread.yield()`: offers the core to anything else that can run, but never parks | A core, unless something else wants it |
| `BackoffIdleStrategy` | Spins, then yields, then parks for a period that doubles up to a maximum. A pass that finds a ready socket starts again at spinning. By default 10 spins, 5 yields and parks from 50 µs to 1 ms; another constructor sets all four | Almost nothing once quiet, for a delay of up to the longest park |
| `TimerSlackAwareBackoffIdleStrategy` | The same, and it lowers the thread's timer slack so that parks shorter than 50 µs are not rounded up to it. Linux only | As `BackoffIdleStrategy` |
| `TimedWaitNotifyIdleStrategy` | Waits for a fixed time, or until another thread sends or queues a task. Never spins, so even a busy thread waits after a pass that found nothing | Almost nothing, for a delay of up to that time on incoming data |

A send or a task from another thread wakes a parked thread, so only incoming data waits for the end of a park.
`WaitNotifyIdleStrategy` has no timeout and incoming data would never wake it, so the constructor rejects it.

## `BusyPollSelectStrategy`

A busy spinning thread sees a ready socket at once, but the packet first had to interrupt a CPU and go through the kernel to
make that socket ready. With kernel busy polling the IO thread itself fetches the packets from the queue of the network card,
without waiting for the interrupt.

```java
IOWorkersGroup ioWorkers = IOWorkersGroupSettings.builder()
        .id("orders")
        .ioWorkerLoadBalancer(NapIdLoadBalancer.getInstance())
        .ioWorkersRebalanceInterval(Duration.ofSeconds(1))
        .ioThreadGroup(IOWorkersGroupSettings.IOThreadGroup.builder()
                .ioThreadCount(4) // at most the number of receive queues of the network card
                .selectStrategy(new BusyPollSelectStrategy())
                .build())
        .build()
        .newInstance();
```

### How it waits

Each `select` polls the card until one of these happens:

- **A socket is ready**: betty handles it, and the next `select` polls again for the full busy poll time.
- **Another thread wakes the selector**, for a send, a task or a stop.
- **The busy poll time passes** without either. The kernel then forgets which queue it was polling, and the thread sleeps as
  with `WakeupSelectStrategy` until an interrupt brings the next packet. Polling then resumes.

So under steady traffic the thread never sleeps. It also sleeps before the first packet, when the kernel does not know yet
which queue to poll.

While it sleeps, it wakes every 10 ms for its periodic checks. That timeout is fixed, and has no effect during the polling.

### What it needs

- **Linux 6.9 or later** and a network card whose driver supports busy polling. Loopback has nothing to poll.
- **The JDK's epoll selector**, which is the default on Linux. If your application chose another one, with
  `-Djava.nio.channels.spi.SelectorProvider` or `IOWorkersGroupSettings.selectorProvider`, the warning says which to change.
- **`--add-opens java.base/sun.nio.ch=ALL-UNNAMED`**, or `=org.lolaf.betty.api` when betty is on the module path.
- **No privilege**, no system setting and no extra library.

When the epoll selector, the JVM option, the kernel or the C library is missing, it logs one warning that names the
cause and then waits as `WakeupSelectStrategy` does. Loopback and a driver without support give no warning: there is just no
gain.

### Getting the most from it

- **Use `NapIdLoadBalancer`, with at most one IO thread per receive queue.** A thread polls one queue at a time, so it helps
  that all its sessions arrive on the same one. Set `ioWorkersRebalanceInterval` too, which is what puts client sessions on
  the right thread.
- **Do not pin the threads to the interrupts' CPUs**: use `NapIdLoadBalancer.getInstance()`, not `getPinningInstance()`. They
  take the packets themselves, so it brings nothing, and was slightly slower in our measurements. See
  [when to pin](load-balancing.md#when-to-pin).
- **Keep the busy poll time above the usual silence between two messages.** It is 50 ms by default, and
  `new BusyPollSelectStrategy(Duration)` sets another. Once it has passed without a packet the thread sleeps, and the next
  message pays for an interrupt and a wakeup.
- **Periodic checks can be late by up to the busy poll time**, such as a TLS handshake timeout. A send, a task or a stop from
  another thread is not: it ends the polling at once.

### What has not been measured

TLS sessions, network cards other than the ones in [Performance](performance.md#the-select-strategies-over-a-real-network),
and listeners that do real work on each message.

## Writing your own

Implement [`SelectStrategy`](../api/src/main/java/org/lolaf/betty/api/ss/SelectStrategy.java): one method waits on the
selector, the other gives what another thread must run to end that wait, or `null` when there is nothing to do.
