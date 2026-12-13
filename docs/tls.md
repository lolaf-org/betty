# TLS

Give a client or a server an `SSLContext` and its sessions use TLS. Without one they are plain TCP. Your listener reads and
sends the same way in both cases.

```java
Client client = ClientBuilder.builder()
        .connectAddress(new InetSocketAddress("example.com", 443))
        .SSLSettings(SSLSettings.builder()
                .sslContext(clientContext)
                .engineSetupForSecureSession(engine -> {
                    SSLParameters parameters = engine.getSSLParameters();
                    parameters.setEndpointIdentificationAlgorithm("HTTPS");
                    engine.setSSLParameters(parameters);
                })
                .build())
        .ioEventsListener(listener)
        .build()
        .newInstance();
```

```java
Server server = ServerBuilder.builder()
        .bindAddress(new InetSocketAddress(9443))
        .serverSSLSettings(ServerSSLSettings.builder().sslContext(serverContext).build())
        .ioEventsListener(listener)
        .build()
        .newInstance();
```

`engineSetupForSecureSession` receives the JDK's `SSLEngine` of each session before its handshake. Choose the protocols, the
cipher suites and the application protocols (ALPN) there. When it throws, the session is closed and the exception is the cause of
the one given to `onFailedSSLHandshake`. Up to version 0.9.6 the exception was only logged, and the session went on without the
rest of the setup.

**A client does not check the server's host name by default.** The JDK only does it for HTTPS connections of its own, so a
client accepts any certificate its trust store accepts, whoever it was issued to. The client above turns the check on. It
compares the certificate with the host given to `connectAddress`: give it the name in the certificate, not an IP address. Betty
never looks names up in DNS for TLS.

## Client certificates

```java
ServerSSLSettings settings = ServerSSLSettings.builder()
        .sslContext(serverContext)
        .needClientAuth(true)
        .build();
```

- `needClientAuth` refuses a client that has no certificate your trust store accepts: its handshake fails.
- `wantClientAuth` asks for a certificate, and accepts a client that has none. It changes nothing when `needClientAuth` is
  set.

**Up to version 0.9.6, `needClientAuth` had no effect** and such a client was accepted. If you cannot upgrade, call
`engine.setNeedClientAuth(true)` in `engineSetupForSecureSession`.

The certificates of the peer are given to `onSSLHandshake`, and to the server's `remoteSessionsFilter`, which can refuse a
session by its certificate:

```java
ServerBuilder.builder()
        .remoteSessionsFilter((address, certificates) -> certificates != null && isKnown(certificates[0]));
```

## Events

| Callback | When |
|---|---|
| `onSSLHandshake` | The handshake succeeded, just before `onConnected` |
| `onConnected` | The session is ready. With TLS this is after the handshake |
| `onSessionRejected` | The `remoteSessionsFilter` refused the session |
| `onFailedSSLHandshake` | The handshake failed or took too long, or `engineSetupForSecureSession` threw. The session is closed |
| `onSSLSessionEnd` | The session is closing, before `onDisconnected` |

A peer has 10 seconds to complete the handshake (`handshakeTimeout`), so that one that connects and stays silent does not
hold a session for ever. `Duration.ZERO` removes the limit.

## Which thread does the handshake

A handshake computes for a while, and by default it does so on the IO thread that serves the session, which delays the other
sessions of that thread. On a server that accepts connections while others are busy, give the handshakes threads of their
own:

```java
ServerBuilder.builder()
        .acceptorIoWorkerGroup(IOWorkersGroupSettings.builder().id("acceptor").build().newInstance());
```

The session moves to its own IO thread once the handshake is done, before `onConnected`.
