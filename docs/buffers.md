# Buffers

Betty reads and writes `java.nio.ByteBuffer`, the JDK's own type. Netty, Mina and Aeron each have a buffer type of their
own, so a message on its way to a `CharsetDecoder`, a `MessageDigest`, an SBE or protobuf codec or a `FileChannel` has to be
wrapped or copied first. Here it already has the type those APIs take.

There is no reference counting. The read buffer belongs to the session, and a buffer borrowed for a send goes back to its
pool by itself.

## Reading

**The buffer given to `onRead` is the session's own read buffer, and the next read overwrites it.** Read what you need
during the call, or copy it.

### Partial messages

Consume whole messages only, and leave an incomplete one in the buffer. The next `onRead` gives it back with the bytes that
followed, so you never have to keep one yourself:

```java
@Override
public void onRead(IOSession session, ByteBuffer message, long localReceiveTimeInNanos) {
    while (message.remaining() >= MESSAGE_SIZE) {
        handle(message);
    }
}
```

### Large messages

The read buffer starts at 8 KB (`readBufferSize`). When a message does not fit, it grows up to 1 MB (`maxReadBufferSize`),
doubling each time. So the buffer can be another one from one call to the next.

- **Set `readBufferSize` for the usual message**, not the largest.
- **`maxReadBufferSize` limits the memory one peer can make you use.** A message over it disconnects the session, after
  `onError` with a `ReadBufferFullException`.
- When your protocol gives the size of a message at its start, a `readBufferGrowthStrategy` of your own can make the buffer
  large enough in one step.

## Sending

```java
ByteBuffer order = session.borrow(64);
order.putLong(orderId).putLong(price);
session.send(order, true);
```

- **Do not flip the buffer.** Betty sends from index 0 to its position. A flipped buffer has its position at 0, and is sent
  as nothing, without an error. After absolute `put` calls, set the position to the end of the message.
- **`true` says that the buffer was borrowed.** Betty returns it to the pool once it is sent or has failed, and you must not
  use it after the call. Pass `false` for a buffer of your own.
- **A borrowed buffer you do not send goes back with `unborrow`**, from the IO thread: use `processTask` from another.

`send(byte[])` copies the array into a borrowed buffer. Other overloads give a callback or a `CompletableFuture` when the
message has left; the callback is the one that allocates nothing. The one that takes a `ByteBufferBuilder` builds the message
on the IO thread just before writing it, which lets a protocol number its messages in the order they leave.

## Sizing the pool

Each session has a pool of 32 buffers of 4 KB by default. **A pool that is too small still works**: betty allocates a buffer
when it has none to lend, so the cost is garbage, not an error.

```java
IOSettings settings = IOSettings.builder()
        .tasksRingBufferSize(1024)
        .writeIoBufferPoolSettings(IOBufferPoolSettings.builder()
                .zone(IOBufferPoolSettings.IOBufferPoolZone.builder().bufferSize(256).poolSize(1024).build())
                .zone(IOBufferPoolSettings.IOBufferPoolZone.builder().bufferSize(16 * 1024).poolSize(32).build())
                .build())
        .build();
```

- **Declare the zones from the smallest buffers to the largest.** A request goes to the first zone whose buffers are large
  enough, and allocates when that one is empty: it does not go on to the next.
- **Give a zone as many buffers as messages can wait to be sent**, which is `tasksRingBufferSize`. Both are 32 by default.
- **Buffer sizes are a multiple of the cache line**, usually 64 bytes.
- [The pool's statistics](statistics.md#buffer-pool-statistics) show whether it is large enough.

The memory of a pool is allocated for each session. With many sessions that are rarely busy at the same time, a server can
share one pool between them with `ioSessionsSharedWriteIoBufferPoolSettings`. It uses less memory, but its threads then
compete for it.

Buffers are outside the heap by default, for reads and for sends, which saves the copy the JDK makes otherwise. Set
`readDirectBuffer(false)` if you need the array behind the read buffer.
