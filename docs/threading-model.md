# Threading model

Betty runs your callbacks on a few threads of its own, the IO threads. Each one serves many sessions, so a callback that
takes time delays all the others on its thread.

## IO threads and groups

An `IOWorkersGroup` holds IO threads. Each has its own selector and is called a worker, `IOWorker`. A session belongs to one
worker, chosen by the group's [load balancer](load-balancing.md), and stays there unless you turn rebalancing on.

Without a group, each client and server creates one with a single thread. To share threads, build a group once and give it to
several of them:

```java
IOWorkersGroup shared = IOWorkersGroupSettings.builder()
        .id("gateway")
        .ioThreadGroup(IOWorkersGroupSettings.IOThreadGroup.builder().ioThreadCount(2).build())
        .build()
        .newInstance();

Server server = ServerBuilder.builder().ioWorkersGroup(shared).bindAddress(address).ioEventsListener(listener).build().newInstance();
Client client = ClientBuilder.builder().ioWorkersGroup(shared).connectAddress(address).ioEventsListener(listener).build().newInstance();
```

The group starts with the first that starts, and stops with the last that stops. IO threads are daemon threads: they do not
keep the JVM running.

A server can accept connections on another
group, `acceptorIoWorkerGroup`, which is worth it [with TLS](tls.md#which-thread-does-the-handshake).

## Which thread runs what

| Callback | Thread |
|---|---|
| `onConnected`, `onRead`, `onDisconnected`, `onError` | The session's IO thread |
| The TLS handshake events, `onSessionRejected` | The session's IO thread, or the acceptor's with an `acceptorIoWorkerGroup` |
| `onWrite` and the callbacks given to `send` | The session's IO thread, when the message has left. When the session is already stopped, the thread that called `send` |
| `onWatermarkEvent` | The thread that calls `send` when the backlog becomes too high, the IO thread when it is low again |
| `onShutdown` | The thread that calls `stop` |
| `onTask` | The session's IO thread |
| `isReadyToConnect` | The client's scheduler thread |

An exception thrown by a callback is logged and the session goes on.

A session's callbacks on its IO thread never run at the same time, so state used only there needs no lock. One listener often
serves many sessions on several threads: keep what belongs to one session in its attachment, `setAttachment`.

## Running code on the IO thread

`session.processTask(task)` runs a short task on the session's IO thread: at once when you are already on it, otherwise after
what is already queued. That is how another thread can touch state that belongs to the IO thread.

A listener can override `onTask` to run those tasks elsewhere. Code that relies on `processTask` to be on the IO thread then
no longer is.

## Doing slow work

Never wait, sleep or call a database in a callback. Copy what you need from the buffer, give it to a thread of your own, and
send the answer from there.

## Sending from any thread

`send` can be called from any thread:

- **From the IO thread**, typically to answer a read, the message goes straight to the socket.
- **From another thread**, it goes into the session's queue and the IO thread writes it.

That queue has 32 places (`tasksRingBufferSize`), shared with tasks. **When it is full, the sending thread waits for a free
place.** Make it larger when threads of yours send in bursts, and the [buffer pool](buffers.md#sizing-the-pool) with it.

An IO thread waits too when it sends to a session of another IO thread, which can [freeze them both](#forwarding-between-sessions).

When a single thread sends on a session, `multiThreadedWriteAPICalls(false)` gives it a faster queue. Two threads sending
with that setting corrupt it, and the IO thread counts as one when your listener answers from `onRead`.

### The order of messages

Messages from one thread leave in the order they were sent. Between threads there is no order: an answer sent from `onRead`
can leave before messages that other threads queued earlier.

`orderedWrites(true)` gives the session one order for all threads. It puts the messages of the IO thread through the queue
too, which [costs some latency](performance.md#one-order-across-threads).

## Forwarding between sessions

A proxy reads from one session and sends what it read on another. From `onRead`, the IO thread of the first session sends to
the second, and when the second is served by another IO thread, the message goes into its queue. If that queue is full, the IO
thread waits, and so do all its sessions. **When the other IO thread forwards the other way and finds this queue full too, both
wait for ever.** Betty logs a warning when an IO thread has waited more than a second for the queue of another one.

A larger `tasksRingBufferSize` only makes it less likely. To rule it out, do one of these:

- **Serve both sessions from the same IO thread**, with a group of one thread for the server and the client. An IO thread never
  waits for its own sessions: the message goes to the socket, or to the queue when the socket is full. When the queue is full too,
  the send fails and its callback says so, so slow down on the [watermark events](back-pressure.md#watermarks) of the
  session you send to. To use more cores, run several such proxies, each with its own group.

  ```java
  IOWorkersGroup proxyThread = IOWorkersGroupSettings.builder()
          .id("proxy")
          .ioThreadGroup(IOWorkersGroupSettings.IOThreadGroup.builder().ioThreadCount(1).build())
          .build()
          .newInstance();

  Server server = ServerBuilder.builder().ioWorkersGroup(proxyThread).bindAddress(address).ioEventsListener(listener).build().newInstance();
  Client client = ClientBuilder.builder().ioWorkersGroup(proxyThread).connectAddress(upstream).ioEventsListener(listener).build().newInstance();
  ```

- **Forward from a thread of your own.** Copy the message in `onRead` and hand it to that thread, which sends it. It may wait
  for a full queue; the IO threads never do. It costs a copy and a thread hop on each message.

## Stopping

`session.stop(deadline)` gives the messages already queued until the deadline to leave, then closes the connection. What the
socket has not taken by then is abandoned, and its callbacks report it.

`onDisconnected` is the last callback of a session. To free what the callbacks use, wait for `session.whenDisconnected()`
rather than for `stop` to return: a stop returns at its deadline even if the IO thread is still in a callback.

`server.stopListening()` refuses new connections and keeps the current ones, for an orderly shutdown.

## Limits of a server

A server holds 1024 sessions at most (`maxSessions`) and closes any connection beyond that as soon as it is accepted. A
`remoteSessionsFilter` can refuse a connection by its address or its certificate; the listener then gets `onSessionRejected`
and never `onConnected`.
