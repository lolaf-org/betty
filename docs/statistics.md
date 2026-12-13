# Statistics

Betty can measure sessions, IO threads and buffer pools. Everything is off by default, since most of it runs on the IO
threads. You give an implementation of what you want to measure, and betty calls it.

| What | Interface | Set with | Called |
|---|---|---|---|
| A session | `IOStats` | `ioStatsProvider` of the client or server | On the IO thread, for each operation |
| An IO thread | `IOWorkerStats` | `ioWorkerStatisticsProvider` of the group | On a statistics thread, every second by default |
| A buffer pool | `IOBufferPoolStats` | `ioBufferPoolStatsProvider` of the pool | On a statistics thread, every second by default |

## Session statistics

`IOStats` is called for each read, write, message and callback, with a start time. It shows where the time of a message
goes: waiting for the IO thread, writing to the socket or running your listener.

```java
class ReadTimes implements IOStats {

    @Override
    public long getTimeInNanos(Operation operation) {
        return operation == Operation.IO_EVENTS_LISTENER_ON_READ ? System.nanoTime() : 0;
    }

    @Override
    public void onIOEventsListenerOnReadCall(IOSession session, long startTimeInNanos) {
        record(System.nanoTime() - startTimeInNanos);
    }
}
```

**Return the time only for the operations you measure.** Betty reads the clock through `getTimeInNanos`, so an operation for
which it returns a constant costs almost nothing.

The provider is asked once per session, so you can measure some and not others: return `IOStats.VoidStats.getInstance()` for
the rest.

## IO thread statistics

`IOWorkerStats` gives, for each thread, the time spent reading, writing and running tasks for each of its sessions, the number
of ready sockets, and whether a session's queue was full. A full queue means that threads of yours had to wait in `send`: see
[Sending from any thread](threading-model.md#sending-from-any-thread).

**The times use the clock of the session statistics.** They stay at zero unless your sessions have an `IOStats` that returns
the time for `IO_SOCKET_READ`, `IO_SOCKET_WRITE` and `IO_THREAD_TASK`, or the group uses `MinIOThreadLoadSessionLoadBalancer`,
which turns that clock on.

## Buffer pool statistics

A pool that is too small still works, so these are the only way to notice it. `LoggingIOBufferPoolStats` is enough for that: it
logs when buffers had to be allocated, and when fewer than 90 % came from the pool.

```java
IOBufferPoolSettings.builder()
        .ioBufferPoolStatsProvider((session, pool) -> new IOBufferPoolStats.LoggingIOBufferPoolStats())
        .zone(IOBufferPoolSettings.IOBufferPoolZone.builder().build())
        .build();
```

- **Starved misses**: the zone had no buffer left. Raise its `poolSize`.
- **Oversize misses**: no zone has buffers that large. Add one.

## Turning them on and off

A provider whose `enabledByDefault` returns `false` starts off. `enableIOStats`, `enableIOWorkerStats` and
`enableIOBufferPoolStats`, on a client or a server, change it while it runs. The first and the last only reach the sessions
connected at that moment.

## The time a message arrived

`trackReceiveTime(true)` in `IOSettings` gives `onRead` the `System.nanoTime()` at which the IO thread saw the socket ready.
With it you can measure how long a message waited behind others. It is off by default, and the argument is then meaningless.
