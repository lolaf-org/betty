# Compared to other I/O libraries

Betty was written for one need: the lowest latency and the least garbage that a TCP library can reach on a standard JVM. Its
figures against the libraries below are in [Performance](performance.md#against-other-libraries).

## When to choose something else

- **You need HTTP, WebSocket, DNS or another protocol ready to use.** Betty gives you bytes over TCP, with or without TLS.
  Netty comes with a large set of protocols.
- **You need UDP, multicast or shared memory between processes.** Look at Aeron.
- **You have one thread per connection and latency is not a concern.** The JDK's blocking sockets are simpler, above all with
  virtual threads.

## Netty

Netty is the usual choice for network applications in Java: proven, with many protocols and a large community. For the
lowest latency it has two limits:

- **Its NIO transport always blocks in the selector.** There is no busy spinning, so a message sent from another thread pays
  for waking the IO thread.
- **It allocates for each message**, 430 bytes per round trip in our benchmark, where betty allocates nothing.

At default settings the round trip of the two is about the same. Netty also has its own buffer type with reference counting,
where betty uses [the JDK's](buffers.md).

## Aeron

Aeron is the only library here that was nominally faster than betty on round trips, though too close to be sure. It is not TCP:
it has a reliable protocol of its own over UDP, so this compares two kinds of transport.

- **Both ends must run Aeron.** Any program in any language can open a TCP connection; only Aeron can talk to Aeron. That is
  fine when both ends are yours, and excludes it for a public API or a counterparty who gives you a host and a port.
- **A stream goes one way.** A request and its answer are two streams to configure.
- **There is a media driver to run**, in your process or beside it.

In exchange it offers what TCP cannot, such as multicast and shared memory.

## Mina and Jetty

Both block in the selector and allocate for each message. Jetty's I/O layer is made for its HTTP server. Jetty's throughput in
our benchmark varied a lot from one iteration to the next.

## The JDK

- **`AsynchronousSocketChannel`** avoids writing a selector loop, but allocates for each operation and does not let you choose
  how its threads wait.
- **A selector loop written by hand** can be as fast as betty: that is what we compare it to, and their round trips are level.
  It is also yours to maintain: partial reads and writes, TLS, reconnection, several threads, back pressure and orderly stops.

## Kernel bypass

A dedicated network card with its library, or DPDK, goes lower than anything above by leaving the kernel's network stack out.
It needs the hardware, often privileges, and a machine set up for it. Betty stops before that line on purpose: a standard
JVM, the TCP stack of the system and ordinary hardware. [Kernel busy polling](select-strategies.md#busypollselectstrategy) gets
part of that gain while staying on this side.
