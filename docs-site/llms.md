# Betty

> Low-latency TCP clients and servers for Java, without garbage, on the standard JVM and TCP stack.

Betty is a library on top of Java NIO for Java 11 and up. It allocates nothing per message, uses the JDK's `ByteBuffer`, and
lets an application choose how its IO threads wait for the network: blocking, busy spinning or Linux kernel busy polling. It
has TLS, reconnection, load balancing of sessions over threads, back pressure events and statistics.

- Maven Central, groupId `org.lolaf.betty`: compile against `betty-api`, with `betty-impl` at runtime scope.
- Entry points: `ClientBuilder`, `ServerBuilder` and the callbacks of `IOEventsListener`.
- A buffer to send must not be flipped, and the buffer given to `onRead` must not be kept after the call.
- Source: https://github.com/lolaf-org/betty, Apache License 2.0.

## Docs

- [Overview](index.md): what Betty is, what it offers and its measured figures
- [Getting started](getting-started.md): Which dependencies do I add, and what do a server and a client look like?
- [Examples](examples.md): Which programs can I run, and what does each one show?
- [Threading model](threading-model.md): Which thread runs my code, from where can I send, and in which order do messages leave?
- [Buffers](buffers.md): How do I read and send without allocating, handle partial messages and size the pool?
- [Back pressure](back-pressure.md): How do I slow down when a peer reads more slowly than I send?
- [TLS](tls.md): How do I secure a connection, check certificates and keep handshakes off the busy threads?
- [Performance](performance.md): What are the measured latency and allocation, against other libraries and between select strategies?
- [Tuning for latency](tuning-for-latency.md): What do I change to lower my latency, in which order, and what does it cost?
- [Select strategies](select-strategies.md): How should my IO threads wait for the network, and what does each way need and cost?
- [Load balancing](load-balancing.md): Which IO thread serves each session, and when do I want NAPI IDs or pinned threads?
- [Statistics](statistics.md): How do I see where the time goes, and whether my pools and queues are large enough?
- [Compared to other I/O libraries](comparisons.md): How does Betty differ from Netty, Aeron and the JDK, and when do I pick one of them?
- [Building](building.md): How do I build Betty, and what does the build check?
