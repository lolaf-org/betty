# Examples

Three programs to read and run, in the [`examples`](../examples) module. It is not published, so build it first:

```bash
./mvnw -T 1C clean install     # from the repository root
java -jar examples/target/ping-example.jar
```

## Ping

[`PingPongExample`](../examples/src/main/java/org/lolaf/betty/examples/ping/PingPongExample.java) starts a server and a client
in one JVM, and sends a 16-byte message back and forth between them every second:

```text
22:02:52.078 [IO-worker-ping-client-0] INFO PingPongExample - connected to localhost/127.0.0.1:9099
22:02:52.078 [IO-worker-ping-server-0] INFO PingPongExample - client connected from /127.0.0.1:44054
22:02:53.069 [IO-worker-ping-client-0] INFO PingPongExample - pong seq=1 rtt=2604us
22:02:54.066 [IO-worker-ping-client-0] INFO PingPongExample - pong seq=2 rtt=228us
22:02:55.066 [IO-worker-ping-client-0] INFO PingPongExample - pong seq=3 rtt=221us
```

Ctrl-C stops it. These are not benchmark figures: the JVM is cold and everything is at its default. The first round trip is
always the slowest.

It shows three things:

- **The read buffer is lent.** The listeners read what they need during `onRead` and keep nothing: see
  [Buffers](buffers.md#reading).
- **A read can stop in the middle of a message.** Both listeners consume whole messages only, with
  `while (message.remaining() >= FRAME_SIZE)`, and betty gives the rest back with the next read.
- **The wait of one second is on a scheduler**, never in a callback: an IO thread that sleeps stops serving its other
  sessions. Sending from the scheduler's thread is safe with the default settings.

## NAPI ID placement

[`NapIdExample`](../examples/src/main/java/org/lolaf/betty/examples/napid/NapIdExample.java) runs a server and four clients
with [`NapIdLoadBalancer`](load-balancing.md#napidloadbalancer), and prints the NAPI ID of each session every five seconds, so
that you can check which thread serves which queue.

**Run it on two machines.** Between two programs on one host, the packets never reach the network card, whatever the address, so
every ID is 0:

```bash
host A:  java -cp examples/target/napid-example.jar org.lolaf.betty.examples.napid.NapIdExample server
host B:  java -cp examples/target/napid-example.jar org.lolaf.betty.examples.napid.NapIdExample client 192.168.1.x
```

The other side does not have to be betty: any TCP server on another machine will do, such as a router's web page.

```text
java -jar examples/target/napid-example.jar client 192.168.1.1 80

11:01:50.888 [main] INFO NapIdExample - adapter wlp0s20f3 at 192.168.1.x with 1 RX queue(s)
11:01:55.927 [napid-reporter] INFO NapIdExample - IO-worker-napid-0: napid-client-1 napId=8205
11:01:55.927 [napid-reporter] INFO NapIdExample - IO-worker-napid-0: napid-client-2 napId=8196
11:01:55.927 [napid-reporter] INFO NapIdExample - IO-worker-napid-0: napid-client-3 napId=8205
11:01:55.927 [napid-reporter] INFO NapIdExample - IO-worker-napid-1: napid-client-0 napId=8204
```

- The two sessions of queue 8205 share a thread, and 8204 is on the other.
- **An ID is only a name.** It is neither the number of the queue nor that of a CPU.
- **The clients were moved there by the rebalance.** A client session has no ID when it is placed; an accepted one has it at
  once.
- **Wifi drivers can have more IDs than queues**, as here: one queue and three IDs. Wired cards have one per queue.

## Watermarks and a slow consumer

[`SlowConsumerExample`](../examples/src/main/java/org/lolaf/betty/examples/watermark/SlowConsumerExample.java) runs a server
that sends as fast as it can to a client that reads 256 KB per second, and shows how the
[watermarks](back-pressure.md#watermarks) keep them in step:

```bash
java -jar examples/target/watermark-example.jar
```

```text
high watermark 512 KB, low watermark 64 KB, client consuming 256 KB every 1000 ms - Ctrl-C to stop
[watermark-producer]     HIGH watermark with 512 KB in flight - producer throttled
[watermark-reporter]     produced 1008 KB/s, consumed 261 KB/s, producer throttled
[watermark-reporter]     produced 0 KB/s, consumed 307 KB/s, producer throttled
[IO-worker-...-server-0] LOW watermark with 64 KB in flight - producer resumed
[watermark-producer]     HIGH watermark with 512 KB in flight - producer throttled
[watermark-reporter]     produced 512 KB/s, consumed 226 KB/s, producer throttled
```

The producer stops at the high mark and starts again at the low one. Over a whole cycle the server sends exactly as fast as the
client reads.

Two settings make sure that it is the watermarks that slow the producer down. The queue and the buffer pool hold every message
the high mark allows, or the producer would wait on a full queue first. Small socket buffers keep the waiting messages in
betty, where it can count them, rather than in the kernel.

## JVM options

The jars open the JDK package that betty needs in their manifest. The padding of the queues can only be set on the command
line, so the examples log an error about it until you do:

```bash
java -XX:-RestrictContended -XX:ContendedPaddingWidth=64 -jar examples/target/ping-example.jar
```

[Tuning for latency](tuning-for-latency.md#1-jvm-options) lists the options for an application of your own.
