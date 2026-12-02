# Self-hosting fx-restate

This is a single-node development setup, not a highly available or authenticated production deployment. Restate owns the durable data and outstanding wakes. The Node worker serves the session, stream and delivery handlers; a running server without a reachable, registered worker cannot process a turn.

## Quickstart: complete one durable turn

Run from the repository root with Node.js 22.12+, npm, curl, Docker and Compose v2. Use a trusted local machine with ports 8080 (ingress), 9070 (admin) and 9080 (worker) available. The [worker](../examples/self-hosted/worker.mjs) runs libfx with a loopback-only scripted model. No provider token, Codex login or model download is needed.

In terminal 1:

```sh
npm ci
npm run build
docker compose up -d
curl -fsS --retry 30 --retry-all-errors --retry-delay 1 http://127.0.0.1:8080/restate/health
node examples/self-hosted/worker.mjs
```

Wait for `Worker listening`. On Docker Desktop the default worker binding is loopback. On native Linux, set `WORKER_BIND` to the host's Docker bridge gateway address (obtain it with `docker network inspect bridge --format '{{(index .IPAM.Config 0).Gateway}}'`) before starting the worker. Compose maps `host.docker.internal` to the host gateway. Restrict access to that interface; don't publish the unsigned worker on a public interface.

In terminal 2, register the worker **once per fresh volume**, then send a prompt:

```sh
curl -fsS -H 'content-type: application/json' \
  -d '{"uri":"http://host.docker.internal:9080"}' http://127.0.0.1:9070/deployments
node examples/self-hosted/prompt.mjs
```

Registration should list `QuickstartSessions`, `QuickstartStreams` and `QuickstartDelivery`. The sender prints `Accepted wrun_…` followed by `Completed wrun_…: end_turn`. Run `node examples/self-hosted/replay.mjs <runId>` with that printed ID to read the stored `turn_start`, `Hello from Restate.` text delta and `turn_end` from a fresh process. To check persistence, leave the worker running, run `docker compose down && docker compose up -d`, wait for ingress health as above, then replay the **same** ID without registering again. Running the prompt script instead starts a new session. The submitter connects to ingress on the host; Restate calls the worker **from the container**, so `localhost:9080` is not a valid registration URI. Inspect `curl -fsS http://127.0.0.1:9070/deployments` if registration fails or the prompt stalls. When done, stop the foreground worker with Ctrl-C and run `docker compose down`.

## Operating the node

- **Restart without resetting.** Keep the same Compose project, named volume, Restate node name, registered worker address, store string and service names. A new volume starts an empty node; changing service names or store can make existing runs appear missing. A worker restart at the same address with unchanged code does not need a fresh deployment registration. Do not force a registration to clear a retry.
- **Stop versus delete.** `docker compose down` stops the stack and retains its named volume. `docker compose down -v` deletes that volume, including sessions, UI and image streams, registrations and pending wakes. Use `-v` only to deliberately discard this demo.
- **Protect the endpoints.** Keep ingress and the worker on trusted networks. Restrict the admin endpoint to operators: registration changes where work and data are sent. Loopback publication limits remote access, not access by other local processes. For a shared deployment, authenticate and encrypt traffic at the network boundary, restrict callers of the worker, and keep provider credentials in the worker's secret store, not prompts, wake envelopes, logs or Compose source. Treat checkpoints, images, UI output and backups as sensitive application data.
- **Watch disk and memory.** Monitor free space on the volume and the size of worker/client processes. Fragmentation bounds individual transfers, not the size of a reconstructed event or chunk. Use bounded page sizes. Interrupted uploads can leave invisible staged fragments; there is no automatic garbage collector. Don't delete fragments by age alone: active uploads and committed manifests may still reference them.
- **Back up and rehearse restore.** A named volume survives container replacement, not host or disk loss. For this single node, stop submissions, quiesce the worker and stop Restate cleanly before taking a consistent backup of its entire data volume. Record the node identity, service/store names, deployment address and exact server/worker versions alongside it. Restore to an isolated network with no live providers or tools: restored pending wakes can run again. Verify registration, a known session and stream, and pending deliveries before admitting traffic. Container-restart coverage is not a backup/restore or failover test.
- **Upgrade deliberately.** Start with the [audited versions](../COMPATIBILITY.md); don't silently switch to `latest`. Back up first, rehearse the upgrade and replay pending work with compatible worker code on an isolated copy. Avoid removing an old deployment while it still has outstanding invocations. A multi-node rollout needs its own replication, backup and availability plan.

## Diagnosing a stalled turn

1. Check `docker compose ps`, Restate logs, and worker logs. An ingress health check establishes server reachability, not worker registration or successful delivery. Check the admin deployment list and verify that its URI is reachable **from Restate**, not just from the submitting client.
2. Correlate the logical `runId` and message ID with the **physical Restate invocation ID** returned by the queue receipt. Inspect that invocation in the admin UI for retry/sleep state. A callback can explicitly request delayed redelivery. `GET /restate/invocation/<invocation-id>/attach` on ingress waits for the original invocation; use a client timeout if it is pending. Attaching is observation, not resubmission.
3. Restore worker reachability and the original registration/configuration before issuing another prompt. Keep libfx's default renewable leases and durable queue (`queueDurable: true`); do not enable queue-provided leases or inline request execution. An accepted prompt is durable input, not proof that its turn finished. Read its UI stream for `turn_end`; an open stream is not itself evidence of a stuck turn.
4. After worker loss, a model call may repeat. For writing tools marked idempotent, have the downstream system persist receipts keyed by libfx's `executionId`; a retry can otherwise apply the effect twice. If a non-idempotent tool reports it may have partly run, reconcile with the external system before manually retrying. Restate wake durability is not exactly-once execution of external effects.

The [server restart test](../tests/integration/restart.test.mjs) exercises container replacement on the same volume with pending and delayed wakes. The [worker crash tests](../tests/integration/worker-crash.test.mjs) exercise interrupted model and tool calls. See the [contract](contract.md) for fencing, stream cursors and retry semantics.
