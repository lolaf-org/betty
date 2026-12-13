# Load balancing

An `IOWorkersGroup` has one or more IO threads, and its load balancer decides which one serves each session. Keep the default
unless one of the others answers a need you have measured.

| Balancer | Gives a new session to | Choose it when |
|---|---|---|
| `MinRegisteredSessionLoadBalancer` (default) | The thread with the fewest sessions | Sessions cost about the same. It is free |
| `MinIOThreadLoadSessionLoadBalancer` | The thread that has been the least busy, over 5 minutes by default | A few sessions are much busier than the others. Measuring that reads the clock around every operation, on every IO thread |
| `DedicatedIOWorkerLoadBalancer` | A thread that has no session | One session's worst latency matters more than how many sessions fit. Have at least as many threads as sessions |
| `NapIdLoadBalancer` | The thread that serves the same receive queue of the network card | You use [`BusyPollSelectStrategy`](select-strategies.md#busypollselectstrategy) on Linux |

```java
IOWorkersGroupSettings.builder()
        .ioWorkerLoadBalancer(DedicatedIOWorkerLoadBalancer.getInstance())
        .ioThreadGroup(IOWorkersGroupSettings.IOThreadGroup.builder().ioThreadCount(4).build())
        .build();
```

The last three use the default whenever they have nothing to go on: every thread still idle at startup, more sessions than
threads, a session whose queue is unknown. The load is always spread.

## Rebalancing

A session stays on its first thread unless you set `ioWorkersRebalanceInterval`. The balancer then checks at that interval
and can move sessions, without disconnecting them:

- the default moves sessions away from threads that have more than their share;
- `MinIOThreadLoadSessionLoadBalancer` moves one session at a time, then waits to see its effect;
- `DedicatedIOWorkerLoadBalancer` gives shared sessions a thread of their own as soon as one is free;
- `NapIdLoadBalancer` follows a session whose queue has changed or has become known.

## `NapIdLoadBalancer`

A network card with several receive queues spreads connections over them, and each queue interrupts a CPU of its own. Linux
names the queue of a connection with a NAPI ID. `NapIdLoadBalancer` reads it and gives all the sessions of one queue to one
IO thread.

That is what `BusyPollSelectStrategy` needs to be at its best, since a thread polls one queue at a time.
[In our measurements](performance.md#the-select-strategies-over-a-real-network) it brought nothing to the other two
strategies.

- **It needs Linux and Java 15 or later.** Over loopback, or between two programs on one host, there is no queue and it works
  as the default balancer.
- **Set `ioWorkersRebalanceInterval`**, to one second for example. The queue of a client session is not known until it has
  received something, so the first choice is made by the default balancer and corrected at the next interval.
- **Have at most one IO thread per receive queue.** Each queue goes to one thread, so any extra thread soon has no session,
  and still holds a core if it spins. Betty logs a warning when a group has too many. `ls -d /sys/class/net/eth0/queues/rx-*`
  lists the queues of `eth0`, and `ethtool -l eth0` shows how many the card can have. Some wifi drivers have
  [more NAPI IDs than queues](examples.md#napi-id-placement): ignore the warning there.
- **The network card chooses the queue**, from the addresses and ports. A few connections can all land on the same one, and
  then the other threads have nothing to do.

`NapIdLoadBalancer.napIdOf` gives the NAPI ID of a channel, and [an example](examples.md#napi-id-placement) prints it for
each session.

### Pinning the threads

`NapIdLoadBalancer.getPinningInstance()` also moves each IO thread to the CPU that takes its queue's interrupts. It checks
after each rebalance, follows an interrupt that moves, and logs each change with its reason:

```text
Pinning IO-worker-orders-0 to CPU 2, which takes the interrupts of the RX queue its sessions arrive on (NAPI ID [8193])
```

#### When to pin

It depends on the select strategy of the IO threads:

| Select strategy | Balancer to use | Why |
|---|---|---|
| `BusyPollSelectStrategy` | `NapIdLoadBalancer.getInstance()`, **no pinning** | The IO thread takes most packets from the card itself, on whichever CPU it runs, so being on the interrupts' CPU brings nothing. It also ties the thread to a CPU that still handles the remaining interrupts, and that may not be your fastest |
| `WakeupSelectStrategy` or busy spinning | The default balancer, **no pinning** | The simplest choice, and as fast in our measurements as `NapIdLoadBalancer` with pinning |
| `WakeupSelectStrategy` or busy spinning, when you want one IO thread per queue | `NapIdLoadBalancer.getPinningInstance()`, **pinning** | An interrupt delivers each packet, so the thread finds it in the cache of the CPU it shares with that interrupt. Without pinning, `NapIdLoadBalancer` was a few microseconds slower than the default balancer |

The differences are small, less than 10 µs of round trip in [our measurements](performance.md#the-select-strategies-over-a-real-network):
measure on your machine before relying on them.

#### What to know

- **It needs `ioWorkersRebalanceInterval` and Linux 6.8 or later.** It needs no privilege and no extra library.
- **Two threads never get the same CPU.** When the interrupts of their queues share one, those threads stay where they are
  and a warning says so. Give each queue a CPU of its own first, and keep `irqbalance` from moving them.
- **A thread you start from a callback inherits the CPU of the IO thread.** Start yours elsewhere. The same happens to a
  `scheduledExecutorService` of several threads given to a client, since a pool starts its threads when it first needs them:
  call `prestartAllCoreThreads()` on it before starting the client.
- **A CPU the process may not use**, in a container for example, is refused: a warning says so, and the thread goes back to the
  CPUs it had until the CPU is allowed.
- **Do not give a spinning IO thread a real-time priority** on that CPU: it can keep the kernel from handling the packets it is
  waiting for.

### Pinning by hand

Do it once the sessions are placed, not at startup: which thread serves which queue depends on the order of the first
connections. `NapIdLoadBalancer.napIdOf` gives the queue of a session, and ringos `RxQueues.cpuOf` the CPU of that queue. Then
call `CLibraryApi.get().setThreadAffinity(cpu)` from the IO thread, for example in a task given to `processTask`.

To pin the threads to CPUs of your choice whatever they serve, give the thread group a `threadFactory` whose threads call
`setThreadAffinity` before running.

## Writing your own

Implement [`IOWorkerLoadBalancer`](../api/src/main/java/org/lolaf/betty/api/io/IOWorkerLoadBalancer.java). Only
`selectIOWorker` is required: it receives the channel and the workers, and returns one. `rebalance` returns the sessions to
move, and `pinsIOWorkers` with `selectCpus` the CPU of each worker.

A worker gives its thread group's name with `getGroup`, so a balancer can send some sessions to the threads that spin and the
others to those that block.
