import assert from 'node:assert/strict';
import { once } from 'node:events';
import http from 'node:http';
import test from 'node:test';
import { RestateContainer, RestateTestEnvironment } from '@restatedev/restate-sdk-testcontainers';
import { createEventStore, createSessionService } from '../../dist/index.js';

const MiB = 1024 ** 2;
const count = 400, inputBytes = MiB / 4, limit = 7;
const runId = 'wrun_scalehistory001';
const creation = { eventType: 'run_created', eventData: { deploymentId: 'test', workflowName: 'libfx/session', input: Buffer.from('{}') } };

// Deterministic, individually identifiable JSON inputs, exactly 100 MiB in total.
function step(i) {
  const prefix = `{"k":"checkpoint","through":null,"data":"${i}:`;
  const input = Buffer.alloc(inputBytes, 97 + i % 26);
  input.write(prefix);
  input.write('"}', inputBytes - 2);
  return { eventType: 'step_created', correlationId: `step_${i}`, eventData: { stepName: 'fx.log', input } };
}

// Observe serialized HTTP entity bodies in both directions, not object sizes or
// Content-Length estimates. Pipe through without buffering or cloning bodies.
async function meter(target, t) {
  const stats = {};
  const proxy = http.createServer((req, res) => {
    const method = req.url.split('/').at(-1);
    stats[method] ??= { calls: 0, maxRequestBytes: 0, maxResponseBytes: 0 };
    const s = stats[method];
    let sent = 0, received = 0;
    const upstream = http.request(new URL(req.url, target), { method: req.method, headers: { ...req.headers, host: new URL(target).host } }, reply => {
      res.writeHead(reply.statusCode, reply.headers);
      reply.on('data', chunk => { received += chunk.length; });
      reply.on('end', () => {
        s.calls++;
        s.maxRequestBytes = Math.max(sent, s.maxRequestBytes);
        s.maxResponseBytes = Math.max(received, s.maxResponseBytes);
      });
      reply.on('error', err => res.destroy(err));
      reply.pipe(res);
    });
    upstream.on('error', err => res.destroy(err));
    req.on('data', chunk => { sent += chunk.length; });
    req.on('error', err => upstream.destroy(err));
    req.pipe(upstream);
  });
  proxy.listen(0, '127.0.0.1');
  await once(proxy, 'listening');
  t.after(() => new Promise(resolve => { proxy.close(resolve); proxy.closeAllConnections(); }));
  return { url: `http://127.0.0.1:${proxy.address().port}`, stats };
}

test('T12: ordered cursor pagination of 100 MiB aggregate event inputs over bounded ingress RPCs', { timeout: 600_000 }, async t => {
  const config = { store: 'scale', sessionName: 'ScaleSession', deliveryName: 'ScaleDelivery' };
  const env = await RestateTestEnvironment.start({
    services: [createSessionService(config.sessionName, config.store, config.deliveryName)],
    storage: 'disk',
    logger: ({ level }, ...args) => { if (level === 'ERROR' || level === 'WARN') console.error(...args); },
    container: () => new RestateContainer('1.7.9').disableRetries().withEnvironment({
      RESTATE_DEFAULT_NUM_PARTITIONS: '1', RESTATE_ROCKSDB_TOTAL_MEMORY_SIZE: '128 MiB',
    }),
  });
  t.after(() => env.stop());
  const { url, stats } = await meter(env.baseUrl(), t);
  const { events } = createEventStore({ url }, config);
  await events.create(runId, creation);
  for (let i = 1; i <= count; i++) assert.equal((await events.create(runId, step(i))).allocated, 1);

  let next = count, cursor, pages = 0, checkedBytes = 0;
  do {
    const page = await events.list({ runId, pagination: { limit, cursor, sortOrder: 'desc' } });
    pages++;
    assert.deepEqual(page.snapshot, { seq: count + 1, seqInBand: 1 });
    assert.equal(page.data.length, Math.min(limit, next + 1));
    for (const event of page.data) {
      assert.equal(event.eventId, `evnt_${String(next + 1).padStart(26, '0')}`);
      assert.equal(event.runId, runId);
      const expected = next === 0 ? creation : step(next);
      assert.equal(event.eventType, expected.eventType);
      assert.equal(event.correlationId, expected.correlationId);
      assert.ok(event.eventData.input.equals(expected.eventData.input), `wrong input at ${next}`);
      if (next > 0) checkedBytes += event.eventData.input.length;
      next--;
    }
    assert.equal(page.hasMore, next >= 0);
    assert.equal(page.cursor, page.hasMore ? `eid:${page.data.at(-1).eventId}` : null);
    cursor = page.cursor;
  } while (cursor);
  assert.equal(next, -1);
  assert.equal(checkedBytes, 100 * MiB);
  assert.deepEqual(Object.keys(stats).sort(), ['append', 'fragment', 'page', 'stage']);
  assert.equal(stats.append.calls, count + 1);
  assert.equal(stats.page.calls, Math.ceil((count + 1) / limit));
  assert.ok(stats.stage.calls > count + 1);
  assert.equal(stats.fragment.calls, stats.stage.calls);
  for (const [method, stat] of Object.entries(stats)) {
    assert.ok(stat.maxRequestBytes <= MiB && stat.maxResponseBytes <= MiB, `${method}: ${JSON.stringify(stat)}`);
  }
  const status = await env.startedRestateContainer.exec(['cat', '/proc/1/status']);
  assert.equal(status.exitCode, 0);
  const serverPeak = /^VmHWM:\s+(\d+) kB$/m.exec(status.output);
  assert.ok(serverPeak, 'missing Restate process RSS high-water mark');
  t.diagnostic(JSON.stringify({ checkedBytes, events: count + 1, pages, ingress: stats,
    nodeClientProxyWorkerPeakRssKiB: process.resourceUsage().maxRSS, restateServerPeakRssKiB: Number(serverPeak[1]) }));
});
