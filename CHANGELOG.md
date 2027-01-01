# Changelog

All notable changes to this project are recorded here, in the format of
[Keep a Changelog](https://keepachangelog.com/en/1.1.0/). This project adheres to
[Semantic Versioning](https://semver.org/spec/v2.0.0.html).

Each released version needs its own `## [x.y.z] - YYYY-MM-DD` heading here **before** the release is
cut: the release workflow refuses to run without one, and the GitHub Release for the tag is created
with that section as its body. Write it in the commit that precedes the release, together with the
matching `[x.y.z]:` link definition at the foot of the file.

## [Unreleased]

## [0.9.9] - 2027-01-01

### Fixed

- **Stopping a client or a server from an interrupted thread could leave connections open**, without `onDisconnected`, and log
  "CRITICAL: uncaught exception in IO Thread". `stop` could also return while an IO thread was still running. It now waits for
  the IO threads to end, then leaves the thread interrupted, as it found it.
- **Stopping a client or a server from one of its own callbacks could leave connections open** in the same way.
- **Two IO threads could freeze when each stopped the other's client or server** from `onRead`.

## [0.9.8] - 2026-12-20

### Added

- **`SelectStrategy.onQueuedWorkDone`**, called after the IO thread handled messages or tasks that other threads queued. Only
  a strategy of your own that waits longer the longer it is idle needs it: start its wait over there.

### Changed

- **Sending from a thread other than the IO thread, or with ordered writes, is faster**: the IO thread writes the message as
  soon as it is woken, without first asking the system whether the socket is ready. It only does so when the socket is full.
  In our benchmarks, against 0.9.7:
  - a round trip with ordered writes takes about 13 % less time, whatever the select strategy;
  - `send` from another thread returns 16 to 30 % sooner with the default select strategy. When the IO thread busy spins, it
    goes from 11 % sooner, with a `ByteBufferBuilder`, to 4 % later (under 1 ns), with a borrowed buffer and no callback;
  - throughput, and round trips without ordered writes, are unchanged.
- **`IOWorkerStats.onSelectedKeysCount` reports a lower number for the same traffic.** It counts how many times the system told
  an IO thread that a connection, some data or room to write was waiting, and those sends no longer ask it. If you alert on
  it, review the threshold: an IO thread that only sends can now report near zero while it is busy.

## [0.9.7] - 2026-12-15

### Added

- **`BusyPollSelectStrategy`, for the lowest latency over a real network**: the IO thread fetches packets from the network
  card instead of waiting for its interrupt, and holds a core under traffic. Use it with `NapIdLoadBalancer`. It needs Linux
  6.9 and `--add-opens java.base/sun.nio.ch=ALL-UNNAMED`; without them it logs a warning and waits normally.
- **Load balancers can pin IO threads to CPUs.** `NapIdLoadBalancer.getPinningInstance()` pins each one to the CPU that takes
  its RX queue's interrupts; it needs Linux 6.8 and `ioWorkersRebalanceInterval`. Your own balancer can do it with
  `pinsIOWorkers` and `selectCpus`.
- **A warning when an IO thread waits more than a second to send to a session of another IO thread.** Two of them waiting on
  each other, as in a proxy, never recover: "Forwarding between sessions" in the threading model page shows how to avoid it.
- **A warning when `NapIdLoadBalancer` has more IO threads than the network cards have RX queues**: the extra ones get no
  session.
- **A documentation site: <https://betty.lolaf.org/>.**

### Changed

- **A TLS client that connects by IP address and checks the host name now checks the certificate against that address**, not
  against its DNS name. Connect by name if the certificate only has a name.
- **`IOEventsListener.onTask` is now called**, for every task given to `IOSession.processTask`; it never was before. If you
  override it, check that it runs the task and calls its callback.
- **`pause` with an immediate deadline no longer sends the messages still queued**: they wait for `resume`. Give it a deadline
  to send them first.
- **The message given to a failed send's callback, or to `onWriteFailure`, is now always flipped**, and its position says how
  much of it was written.
- **The `-XX:AutoBoxCacheMax` message is logged at info level and suggests a much smaller value.** The former one could waste
  megabytes of heap.

### Security

- **`ServerSSLSettings.needClientAuth(true)` had no effect**: clients without a certificate were accepted. If you cannot
  upgrade, call `engine.setNeedClientAuth(true)` in `engineSetupForSecureSession`.
- **A session went on when `engineSetupForSecureSession` threw.** It is now refused, and `onFailedSSLHandshake` receives the
  exception.
- **A slow DNS server could freeze the sessions of a TLS server** each time a client connected.
- **A silent peer could hold a TLS session for ever**, despite `handshakeTimeout`, when rebalancing moved it during its
  handshake.

### Fixed

- **IO threads could freeze, with all their sessions**, when two of them stopped, moved or handed over many sessions of each
  other at once, or when rebalancing moved a session whose queue was full.
- **Rebalancing could break a session it moved**: corrupt its stream, restart it while paused, keep it in memory once stopped,
  or make `send` throw a `StackOverflowError`.
- **A session could go silent, its connection left open**, when several sessions left the same IO thread at once.
- **A session stopped while its IO thread was stopping could stay open**, and `whenDisconnected` never completed.
- **`pause` and `resume` could block for ever**, for example on a disconnected session or when the session's queue was full.
- **When a session's queue was full**, a borrowed buffer could be lost to the pool, the low watermark event could never come, and
  waiting threads used more CPU than needed.
- **`onWriteFailure` received an empty buffer** for a `send(byte[])` on a stopped session.
- **`MinIOThreadLoadSessionLoadBalancer` measured the load wrongly**: it missed part of the TLS, accept and connect time,
  counted some writes twice, and measured nothing once `IOWorkerStats` were turned off.
- **`NapIdLoadBalancer` left IO threads without sessions** when several groups used different network cards.
- **`IOWorkerStats` were often collected only once, without the read time of TLS sessions, and stopped for good if your
  implementation threw.** `onStatsCollectionStart` and `onStatsCollectionEnd` are now called once per period, not once per
  session, and threads without sessions are reported too.
- **`enableIOWorkerStats` threw a `NullPointerException`** on a client or server that was never started.
- **`IOStats.onSocketRead` and `onSocketWrite` received zero as start time**, unless `IOWorkerStats` were on.
- **`IOBufferPoolStats.onHitRatio` received `NaN`** when no buffer was asked for during a period. It is no longer called then.
- **`SelectStrategy.wakeupAction` was called for each new session**, instead of once per selector.

## [0.9.6] - 2026-11-27

### Added

- **`IOSession.whenDisconnected()`, also returned by `IOSession.stop`,** completes once the session is disconnected and
  `onDisconnected` has returned. No callback for that session runs after it, so this is the moment to release what
  your listener uses, even when `stop` returned before the session was closed, or when the peer closed it and nobody
  called `stop`. It completes on the IO thread: hand slow work to an executor. Code calling `stop` needs recompiling,
  and code implementing `IOSession` must implement `whenDisconnected` and return it from `stop`.

### Fixed

- **`IOSession.stop` no longer takes 30 seconds when the IO thread is held in application code.** Called from outside
  the IO thread while a listener callback blocked, it waited 30 seconds for the disconnection whatever its deadline. As
  before 0.9.2, it now waits until the deadline, at least 100 ms, then returns and logs that the IO thread is busy or
  stuck; the session still closes once that thread is free, or when its IO worker stops. A stop with an immediate
  deadline therefore no longer blocks until a held IO thread lets go: it may return while the session is still open.

## [0.9.5] - 2026-11-23

### Fixed

- **`IOSession.stop` closes a session whose peer stopped reading once its deadline has passed.** It used to wait 30
  seconds, log that the IO thread was stuck, and leave the connection open. Messages the socket has not taken by the
  deadline are now abandoned and reported to their senders as failed. A stop with an immediate deadline still sends
  everything the peer is reading.
- **A TLS write that fails partway through a message is reported failed once.** When the connection dropped while a
  message was half written, its callback ran a second time on disconnect and its `ReleasableMessageSendingContext` was
  released twice, so a pooled context could end up shared by two later messages.

## [0.9.4] - 2026-11-16

### Added

- **Messages larger than the read buffer are received whole.** When an incomplete message fills the read buffer, the
  buffer now grows, up to the new `IOSettings.maxReadBufferSize` (1 MB by default). A message past that limit
  disconnects the session after `onError` with a `ReadBufferFullException` naming the session and the limit. Set
  `maxReadBufferSize` equal to `readBufferSize` to turn growth off and keep only that error.
- **`IOSettings.readBufferGrowthStrategy` chooses how the read buffer grows**, doubling by default. It sees the start
  of the incomplete message, so a strategy that knows your framing can read the message length and size the buffer for
  it in one step.
- **A warning at startup when the JDK selector will allocate on every read.** On Linux and macOS, the JDK selector
  allocates a small object for each ready socket whose file descriptor is above 127, which any busy process reaches.
  Betty now logs this once, with the process's descriptor limit, unless `-XX:AutoBoxCacheMax` is set to widen the
  cache that avoids it.
- **`IOWorker.connect`** connects a socket on the worker's IO thread and creates its session there. A failed attempt
  closes the socket and is reported to `IOEventsListener.onDisconnected` with a null session.
- **`ServerBuilder.maxSessions` bounds the connections a server holds open, 1024 by default.** Connections still in
  their TLS handshake count. Past it, a new connection is closed as soon as it is accepted, so a flood of connections
  cannot take every socket and buffer the process has. A warning is logged when the server starts refusing. A server
  that serves more than 1024 sessions must raise it.

### Changed

- **A burst of new connections no longer holds up the sessions already served.** An IO thread now sets up a bounded
  number of new connections between two rounds of reads and writes, instead of all the waiting ones.
- **A client connects as soon as it starts.** Its first connection attempt used to wait one `connectionRetry`, 1 s by
  default; that delay now applies only between attempts.
- **A write or task sent from another thread now wakes an IO thread that is parked by `BackoffIdleStrategy`.** With
  `IdleStrategySelectStrategy`, such a write used to wait for the rest of the park, up to 1 ms with the defaults; it is
  now picked up at once. Incoming data still waits for the park to end.
- **`IdleStrategySelectStrategy` now accepts `TimedWaitNotifyIdleStrategy`**, since the thread is woken for work
  queued from other threads and its wait is bounded. `WaitNotifyIdleStrategy` is still refused.
- **`SelectStrategy.requireSelectorWakeup()` is replaced by `wakeupAction(Selector)`**, which returns what to run to
  wake the IO thread, or `null` if nothing needs to be run. A custom strategy that returned `true` should return
  `selector::wakeup`, and one that returned `false` should return `null`.
- **`IdleStrategySelectStrategy` now takes a `Supplier<IdleStrategy>`, and each IO thread gets its own instance.**
  Before, the threads of a thread group shared a single idle strategy. Their backoff state got mixed, and a wakeup
  could reach the wrong thread. Replace `new IdleStrategySelectStrategy(new BackoffIdleStrategy())` with
  `new IdleStrategySelectStrategy(BackoffIdleStrategy::new)`.

### Fixed

- **Stopping a client while it connects no longer fails with a `NullPointerException`** thrown from the JDK selector,
  and no longer leaves the connecting socket open.
- **A client tries its next address after any failed connection attempt.** An address that could not be resolved, or
  a connection that failed with an error other than a refusal, used to stop the client from connecting again.
- **A connection still in progress when its IO worker stops is now closed.** It used to stay open.
- **A plain session no longer stalls on a message larger than its read buffer.** It used to stop delivering data
  without reporting any error.
- **A connection the server could not set up is now closed.** When creating its session failed, for example on
  invalid settings returned by `IOEventsListener.getIOSettings`, the error was logged but the peer stayed connected,
  waiting for an answer that never came.
- **A TLS session no longer fails on a message larger than about 16 KB** with an `IllegalStateException` reading
  `BUFFER_OVERFLOW while reading, should have never happened`.
- **Writing into a borrowed buffer after its session closed no longer crashes the JVM.** A session freed its buffer
  pool's memory when it closed, even while another thread still held a buffer borrowed from it, and the next write
  into that buffer crashed the JVM. The memory is now released only once every buffer is back, and otherwise left to
  the garbage collector.

## [0.9.3] - 2026-10-12

### Added

- **A message builder is told when its message is queued instead of written at once.**
  `IOWriter.ByteBufferBuilder.onQueued()` is called, before `send` returns, when a builder handed over on the IO
  thread has to wait, behind a write still going out or on a paused session. A protocol can then copy what the builder
  needs and free its own objects right away. It does nothing by default.

### Fixed

- **A TLS message no longer stalls when the socket is full.** Its end could stay unsent until the next send, while
  the message was already reported sent.
- **`InstanceProvider.getSpiInstance` finds the implementation from any thread.** It looked only through the calling
  thread's context class loader, so a thread that cannot see the application failed with a `NoSuchElementException`

## [0.9.2] - 2026-09-27

### Added

- **`IOSession.isConnected()`**, true from `IOEventsListener.onConnected` until `IOEventsListener.onDisconnected`.

### Fixed

- **`processTask` no longer blocks forever once the session has no IO thread left.** A task submitted from another
  thread to a disconnected session, or one whose IO worker is gone, is handed to its callback with an `EOFException`.
  Once the queue was full, such a call used to block forever.
- **`stop()` on a session is more reliable.** It no longer closes the connection in an unsafe way after a short timeout;
  it waits, up to 30 seconds, until the session is fully closed. Stopping an `IOWorker` now also closes the sessions
  still
  running on it, and a session rejected by the `RemoteSessionsFilter` no longer receives `onShutdown`.
- **Stopping a session from its own `onRead` now waits for `onRead` to finish.** The connection used to close right
  away, so `onDisconnected` was called while `onRead` was still running, and the end of `onRead` worked on a closed
  session. The connection now closes as soon as `onRead` returns, and `onRead` is not called again: over TLS, data
  that arrived in the same read used to be handed to it after the stop.
- **A `send` from another thread no longer blocks forever on a disconnected session.** When the send queue was
  full as the session closed, the call waited forever; it now fails like a send to a stopped session.
- **`onConnected` always runs on the session's IO thread.** A socket passed to `IOWorker.register` from another thread
  used to get its `onConnected` on that thread.
- **A session closed while starting no longer stays counted in its `IOWorker`.** This happened on a TLS handshake
  failing at once, or a `stop()` from `onConnected`. A TLS handshake that cannot even begin now triggers
  `onFailedSSLHandshake`.
- **Migrating a session to a stopped `IOWorker` fails instead of hanging.** The returned future never completed and the
  session stopped being served; the future now fails and the session stays on its worker.
- **With an `acceptorIoWorkerGroup`, a server's TLS handshake runs entirely on the acceptor.** Only its first step did;
  the rest ran on the worker chosen for the session, adding latency to that worker's other sessions. The session now
  moves once the handshake is done: `onSSLHandshake` runs on the acceptor, `onConnected` on the session's worker.
  Without an acceptor group, the whole handshake runs on the session's worker.
- **A TLS client that connects and then sends nothing is closed after the handshake timeout** when the server routes
  it to another worker than the one accepting. It used to stay open.
- **`migrateIOSession` called from a callback no longer risks hanging the `IOWorker`.** When too many commands were
  already pending on that worker, the IO thread waited for itself forever; the returned future now fails instead.

## [0.9.1] - 2026-09-21

### Fixed

- **A session is disconnected once.** Interrupting a `stop()` could fire `onDisconnected` twice and make a client dial
  twice.
- **Cancelling a pending reconnection no longer interrupts the client's scheduler thread**, which could break a task
  the application was running on the same scheduler.
- **A `ReleasableMessageSendingContext` is released when a write is refused up front.** A send to a stopped session,
  and a future-based send from the IO thread that found the write ring full, failed without releasing its context,
  so a pooled context was never returned to its pool.

## [0.9.0] - 2026-09-12

First public release. Betty is asynchronous NIO networking for Java that must not allocate or block on its hot path -
the transport under a low-latency trading stack. It runs on Java 11 or later, is compiled to Java 11 bytecode, and
depends on [ringos](https://github.com/lolaf-org/ringos) and SLF4J and nothing else.

### Added

- **Two artifacts.** `betty-api` carries `Client`, `Server` and their builders, `IOSession`, `IOWorker`,
  `IOWorkersGroup`, the `IOEventsListener` callbacks, the settings types, select strategies and `IOStats`, and holds
  no networking code at all; `betty-impl` is the NIO implementation, selected at runtime through a `ServiceLoader`
  lookup, so nothing in your code ends up naming an internal class. Compile against the first and put the second on
  the runtime classpath.
- **Pooled buffers on both directions.** A read and a write allocate nothing: the buffer handed to `onRead` belongs
  to the pool and is recycled when the callback returns, and a buffer borrowed for a write is returned by betty
  rather than by you. A pool's zones are offered a borrow in declaration order, so declare them smallest first.
- **`MessageSentCallback` and `ByteBufferBuilder`**, the allocation-free alternatives to a `CompletableFuture`: the
  builder defers building until the IO thread is about to write, which is what lets a protocol number its messages in
  send order. A `ReleasableMessageSendingContext` is released once the write is over, on the failure path as well as
  the success one.
- **Select strategies, set per `IOThreadGroup`** rather than per group of workers, so one client or server can spend
  a core on the sessions that matter and block on the rest. `WakeupSelectStrategy` is the default and blocks in
  `select()`; `IdleStrategySelectStrategy` never blocks and takes a ringos `IdleStrategy` to decide how hard to wait,
  so a cross-thread write needs no selector wakeup.
- **Four load balancers** placing sessions across an `IOWorkersGroup`: fewest registered sessions (the default),
  lowest EMA of IO CPU time, one session per worker, and `NapIdLoadBalancer`, which reads the NIC's
  `SO_INCOMING_NAPI_ID` so the sessions one RX queue feeds are drained by one thread. The last three fall back to the
  default whenever what they count is unavailable, so none of them is a correctness decision. Placement is once
  unless an `ioWorkersRebalanceInterval` is set, and then each balancer revises itself on that timer.
- **Write watermarks and back pressure**, so a slow consumer is visible before it is a problem, and an optional
  ordered-writes guarantee for protocols that cannot have an IO-thread send overtake what another thread queued.
- **TLS** through an `SSLContext` you supply, with the peer certificates handed to you and a remote-sessions filter
  consulted after the handshake.
- **`IOStats`**, which is the clock the library reads through rather than an accumulator: an implementation that does
  not time an operation returns a constant and no clock call is made for it, so measurement is genuinely free when it
  is off. A receive timestamp is handed to `onRead` under its own setting.

[0.9.9]: https://github.com/lolaf-org/betty/releases/tag/v0.9.9
[0.9.8]: https://github.com/lolaf-org/betty/releases/tag/v0.9.8
[0.9.7]: https://github.com/lolaf-org/betty/releases/tag/v0.9.7
[0.9.6]: https://github.com/lolaf-org/betty/releases/tag/v0.9.6
[0.9.5]: https://github.com/lolaf-org/betty/releases/tag/v0.9.5
[0.9.4]: https://github.com/lolaf-org/betty/releases/tag/v0.9.4
[0.9.3]: https://github.com/lolaf-org/betty/releases/tag/v0.9.3
[0.9.2]: https://github.com/lolaf-org/betty/releases/tag/v0.9.2
[0.9.1]: https://github.com/lolaf-org/betty/releases/tag/v0.9.1
[0.9.0]: https://github.com/lolaf-org/betty/releases/tag/v0.9.0
