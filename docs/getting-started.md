# Getting started

## Dependencies

Betty is on [Maven Central](https://central.sonatype.com/namespace/org.lolaf.betty) and runs on Java 11 and later.

```xml
<dependency>
    <groupId>org.lolaf.betty</groupId>
    <artifactId>betty-api</artifactId>
    <version>${betty.version}</version>
</dependency>
<dependency>
    <groupId>org.lolaf.betty</groupId>
    <artifactId>betty-impl</artifactId>
    <version>${betty.version}</version>
    <scope>runtime</scope>
</dependency>
```

| Module | What it holds |
|---|---|
| `betty-api` | What you compile against: `Client`, `Server` and their builders, `IOSession`, the `IOEventsListener` callbacks, the settings, select strategies, load balancers and statistics |
| `betty-impl` | The NIO implementation, found at runtime |

`betty-impl` brings what it needs at runtime, so there is nothing else to add. Betty logs through SLF4J: add the provider of
your choice. Both jars have a module name, `org.lolaf.betty.api` and `org.lolaf.betty.impl`, for an application on the module
path.

## A server

This one sends back what it receives:

```java
Server server = ServerBuilder.builder()
        .id("echo-server")
        .bindAddress(new InetSocketAddress("localhost", 9090))
        .ioEventsListener((session, message, localReceiveTimeInNanos) -> {
            ByteBuffer answer = session.borrow(message.remaining());
            answer.put(message);
            session.send(answer, true);
        })
        .build()
        .newInstance()
        .start();
```

`start` returns at once, and betty's IO threads do not keep the JVM running: a program that only has a server must keep a
thread of its own alive.

## A client

```java
Client client = ClientBuilder.builder()
        .id("echo-client")
        .connectAddress(new InetSocketAddress("localhost", 9090))
        .ioEventsListener(new IOEventsListener() {
            @Override
            public void onConnected(IOSession session) {
                session.send("hello".getBytes(StandardCharsets.UTF_8));
            }

            @Override
            public void onRead(IOSession session, ByteBuffer message, long localReceiveTimeInNanos) {
                System.out.println(StandardCharsets.UTF_8.decode(message));
            }
        })
        .build()
        .newInstance()
        .start();
```

`start` does not wait for the connection and does not fail when nothing listens: the client tries again every second
(`connectionRetry`), and after each disconnection, until you stop it. With several `connectAddress` it tries them in turn.

Stop both with the time you give to messages on their way out:

```java
client.stop(Deadline.of(Duration.ofSeconds(1)));
server.stop(Deadline.of(Duration.ofSeconds(1)));
```

## Three rules to know

- **The buffer given to `onRead` is only yours during the call.** Read it or copy it, never keep it.
- **A buffer to send is not flipped.** Fill it and send it as it is.
- **Never block in a callback.** Its thread serves other sessions too.

[Buffers](buffers.md) and [Threading model](threading-model.md) explain them.

TCP is a stream: a read can hold several messages, or only a part of one. The examples above ignore that;
[Partial messages](buffers.md#partial-messages) shows how to handle it.

## JVM options

None is required. For an application that looks for low latency, start with these:

```text
-XX:-RestrictContended -XX:ContendedPaddingWidth=64
-XX:AutoBoxCacheMax=65536
--add-opens java.base/jdk.internal.misc=ALL-UNNAMED
```

[Tuning for latency](tuning-for-latency.md#1-jvm-options) says what each one does.

## What to read next

- [Examples](examples.md): three programs to run.
- [Threading model](threading-model.md): which thread runs your code.
- [Select strategies](select-strategies.md): the main choice between latency and CPU.
