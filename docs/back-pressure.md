# Back pressure

When a peer reads more slowly than you send, the messages wait in your process. Betty tells you when too many wait and when
you can go on, but it never refuses a message: slowing down is up to you.

## Watermarks

Betty counts the bytes that were given to `send` and have not reached the socket. `onWatermarkEvent` is called once each time
the count crosses a mark:

- with `true` when it reaches `writeHighWatermark`, 32 MB by default: stop producing;
- with `false` when it is back to `writeLowWatermark`, 8 KB by default: start again.

```java
@Override
public void onWatermarkEvent(IOSession session, boolean highWatermarkReached, long bytesLeftToWrite) {
    producing = !highWatermarkReached;
}
```

Make `producing` volatile: the first call comes on the thread that sends, the second on the IO thread.

Set both marks to 0 to turn this off.

**Ignoring the event costs memory.** The producer goes on borrowing buffers, the pool runs out, and betty allocates new ones.

## The queue can fill first

Messages sent from other threads wait in a queue of `tasksRingBufferSize` places, 32 by default. When it is full, `send` waits
for a free place, so your producer may be slowed down before it reaches the high mark. If you prefer the event to the wait,
make the queue and the [buffer pool](buffers.md#sizing-the-pool) large enough for all the messages that fit under the high
mark.

An IO thread never waits for its own sessions: its messages go straight to the socket, and into the queue only when the socket
is full. If the queue is full too, the send fails and its callback says so. On the session of another IO thread it waits like
any other thread, which [can freeze both](threading-model.md#forwarding-between-sessions).

## Pausing a session

`session.pause(deadline)` stops reading from a session and writing to it, after giving current work until the deadline to
finish. The receive buffers of the two hosts then fill up, and TCP slows the sender down. `session.resume()` goes on.

Tasks still run on a paused session. One given to `processTask` from another thread shares the session's queue with the
messages, so those waiting there are sent along with it.

Call `pause` from a thread that is not an IO thread, since it waits for the work of the session's IO thread to finish.

## Sharing an IO thread fairly

By default an IO thread writes all that a session has queued before it goes to the next one. `maxBytesCountPerWriteCycle`
limits what one session can write in a row, so that a busy one does not delay the others. It makes the busy session a little
slower.

## Try it

[The slow consumer example](examples.md#watermarks-and-a-slow-consumer) shows a server that sends as fast as it can to a client
that reads slowly, and settles at the speed of the client.
