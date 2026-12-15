# Betty

[![build](https://github.com/lolaf-org/betty/actions/workflows/build.yml/badge.svg)](https://github.com/lolaf-org/betty/actions/workflows/build.yml)
[![Maven Central](https://img.shields.io/maven-central/v/org.lolaf.betty/betty-api)](https://central.sonatype.com/artifact/org.lolaf.betty/betty-api)
[![Quality gate status](https://sonarcloud.io/api/project_badges/measure?project=lolaf-org_betty&metric=alert_status)](https://sonarcloud.io/summary/new_code?id=lolaf-org_betty)
[![License](https://img.shields.io/badge/license-Apache%202.0-blue.svg)](LICENSE.txt)
[![Documentation](https://img.shields.io/badge/docs-betty.lolaf.org-blue.svg)](https://betty.lolaf.org/)
[![Javadoc](https://javadoc.io/badge2/org.lolaf.betty/betty-api/javadoc.svg)](https://javadoc.io/doc/org.lolaf.betty/betty-api)

**TCP networking for low-latency Java**: clients and servers that allocate nothing per message and let you choose how their
threads wait for the network.

Betty is a small library on top of Java NIO. It runs in your process, on Java 11 and up, and depends only on
[ringos](https://github.com/lolaf-org/ringos), its sister library for queues and thread idling, and on SLF4J.

- **9 µs round trip over loopback** with a busy spinning thread, level with a selector loop written by hand on the JDK
- **Less than a tenth of a byte allocated per round trip**, where Netty allocates 430 bytes
- **25 % more messages over a real network than with busy spinning**, with Linux kernel busy polling

See [Performance](docs/performance.md) for the full measurements, the machines and what the figures do not show.

## What you get

- **Clients and servers** over TCP, with automatic reconnection, several addresses to try and an orderly stop.
- **Pooled buffers** of the JDK's own type, `ByteBuffer`, without reference counting; see [Buffers](docs/buffers.md).
- **Select strategies**: block to save CPU, busy spin, or let the kernel poll the network card, for each group of threads;
  see [Select strategies](docs/select-strategies.md).
- **Load balancing** of sessions over the IO threads, by count, by load, one thread each or by receive queue of the network
  card, with optional CPU pinning; see [Load balancing](docs/load-balancing.md).
- **TLS** that gives you the certificates of the peer and never blocks an IO thread on a silent one; see [TLS](docs/tls.md).
- **Back pressure**: events that tell a producer when to stop and when to go on; see [Back pressure](docs/back-pressure.md).
- **Statistics** per session, IO thread and buffer pool, that cost nothing while off; see [Statistics](docs/statistics.md).
- **An API apart from its implementation**: you compile against `betty-api` only, also as a Java module.

## Why another I/O framework

When latency counts, you tune how a thread waits for the network, which core it runs on and how much CPU you spend to save a
microsecond. The usual libraries keep those choices to themselves.

**Netty** always blocks in the selector with its NIO transport, and allocates for each message. **Aeron** can be faster, but
it is not TCP: both ends must run it, which excludes a public API or a counterparty who gives you a host and a port. So teams
with a latency budget write their own selector loop, and then maintain it for ever.

**Betty is that loop as a library**: as fast as the one written by hand, without garbage, and with TLS, reconnection, back
pressure and load balancing already done. It stays on a standard JVM, the TCP stack of the system and ordinary hardware.

[Compared to other I/O libraries](docs/comparisons.md) says more, including when to choose one of them instead.

## Getting started

Betty is on [Maven Central](https://central.sonatype.com/namespace/org.lolaf.betty):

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

A server that sends back what it receives:

```java
Server server = ServerBuilder.builder()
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

[Getting started](docs/getting-started.md) goes on with a client and the three rules to know, and [Examples](docs/examples.md)
has programs to run.

## Documentation

- **Using betty**: [Threading model](docs/threading-model.md), [Buffers](docs/buffers.md),
  [Back pressure](docs/back-pressure.md), [TLS](docs/tls.md), [Statistics](docs/statistics.md)
- **Performance**: [Performance](docs/performance.md), [Tuning for latency](docs/tuning-for-latency.md),
  [Select strategies](docs/select-strategies.md), [Load balancing](docs/load-balancing.md)
- **Contributing**: [Building](docs/building.md), [CONTRIBUTING.md](CONTRIBUTING.md), [Changelog](CHANGELOG.md)

## Support

Support is community only, on a best-effort basis: [issues](https://github.com/lolaf-org/betty/issues) are read and answered,
with no guaranteed response time.

## Licence

Apache License 2.0.
