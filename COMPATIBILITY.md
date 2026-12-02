# Audited releases

The lockfile pins the JavaScript dependency graph. The package targets Node.js 22.12 or later. Development and replay tests ran on Node.js 24.13.0. libfx also supports the Node.js 20.19 line.

| Component | Release | Source revision | License |
| --- | --- | --- | --- |
| libfx | 0.0.18 | [a9fe3624](https://github.com/vercel-labs/fx/tree/a9fe3624d1059becd0932032f18c4226d6cde505/sdk) | Apache-2.0 |
| @workflow/world (audit reference) | 5.4.1 | [39ec7c21](https://github.com/vercel/workflow/tree/39ec7c21217e2e5c51beb44444919559000f4971/packages/world) | Apache-2.0 |
| @restatedev/restate-sdk, @restatedev/restate-sdk-clients, @restatedev/restate-sdk-testcontainers | 1.18.4 | [f44eab6a](https://github.com/restatedev/sdk-typescript/tree/f44eab6ac112bb22d207b0d8bce424935c01cca0) | MIT |
| Restate server | 1.7.9 | [tested image revision](https://github.com/restatedev/restate/tree/64d12f01368b66cf88a3f78ba4397f129b623fc9), [release tag commit](https://github.com/restatedev/restate/tree/fb0ca137d5fc1c86cda5a7d8ef653c5ab201fe6c) | Business Source License 1.1 |

The npm provenance attestations identify the FX, Workflow and Restate SDK source revisions. The installed libfx durable.js matches the pinned source byte for byte. The tested Restate server binary reported 1.7.9. Its image had repository digest sha256:329e32e12059610b681e165161bcd0722d193325b6c893bc46bfec72cd54b595 and the image revision above. The SDK and CLI have independent version numbers.

The session, stream and delivery services have run against this server. Tests cover sender-crash recovery with a real libfx image prompt, byte-identical image reads, UI replay, concurrent batch publication and closure, stale writers, and fragmented checkpoints. A single-node 1.7.9 server also recovered its session log, open UI stream, closed image stream, retrying wake and scheduled wake after SIGKILL and container replacement using the same Docker volume. Worker SIGKILL tests verify redelivery during a model request and after a writing tool has applied an external effect. They cover both libfx tool idempotency modes and reuse of the tool execution ID on automatic retry. The [self-hosted acceptance checks](docs/acceptance.md) also cover lost acknowledgements, equivalent scripted output on the bundled Local World, isolated stores with overlapping IDs, dropped stream responses, 100 MiB of aggregate history, and a clean npm tarball installation. See the [benchmark report](docs/benchmarks.md) before sizing a deployment. Cloud and full World conformance remain unverified. The package contains original implementation and tests. The npm tarball includes only compiled adapter code and documentation. libfx supplies platform-specific engine binaries through its own optional dependencies.
