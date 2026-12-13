# Building

You need JDK 17 or later to build. The jars run on Java 11 and later. The build checks both.

```bash
./mvnw -T 1C clean install
```

Beyond the tests, the build fails on:

- **Javadoc references.** A `{@link}` that does not resolve is an error. Those to accessors that Lombok generates work.
- **Licence headers.** `./mvnw license:format` adds the one a new file needs.
- **The module path.** `betty-module-path-test` loads the jars as Java modules, and fails when two of them hold the same
  package. Only applications with a `module-info` would notice that otherwise.

**A module must not declare its own `<argLine>`**: it would replace the shared test arguments without a word. Add to
`surefire.argLine.extra` instead.

[CONTRIBUTING.md](../CONTRIBUTING.md) has the rest: the tests, and what a change to the IO path must respect.

To run the benchmarks, see [`benchmarks/README.md`](../benchmarks/README.md).
