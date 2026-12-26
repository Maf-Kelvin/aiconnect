// A task of a 2025-11-25 server whose `tasks/result` answer is lost on its way, as a server that restarts, a gateway
// with a time limit or a network that changes loses it. A proxy in front of the server of taskServers.testing.ts
// answers the first `tasks/result` itself, over real HTTP, and passes every other request on.

import assert from 'node:assert/strict';
import { once } from 'node:events';
import { createServer, request as forward } from 'node:http';
import type { ServerResponse } from 'node:http';
import type { AddressInfo } from 'node:net';
import { test } from 'node:test';
import type { TestContext } from 'node:test';
import { setTimeout as delay } from 'node:timers/promises';
import { McpToolSource } from '../mcpToolSource.ts';
import { INTERRUPTED } from '../toolError.ts';
import { legacyTaskServer, listening } from './taskServers.testing.ts';

type Loss = (response: ServerResponse) => void;

// Ends or resets the answer's event stream once the client has its headers.
function eventStream(end: (response: ServerResponse) => void): Loss {
  return (response) => {
    response.writeHead(200, { 'content-type': 'text/event-stream' }).flushHeaders();
    setTimeout(() => end(response), 50);
  };
}

const LOSSES: Record<string, Loss> = {
  'a stream that ends': eventStream((response) => response.end()),
  'a connection reset': eventStream((response) => response.socket?.destroy()),
  'a gateway 504': (response) => response.writeHead(504).end('Gateway Timeout'),
  'an unreadable body': (response) => response.writeHead(200, { 'content-type': 'application/json' }).end('{"json'),
};

// A source on a task server, whose proxy gives the first `lost` requests of `tasks/result` to `lose`.
async function setup(t: TestContext, lose: Loss, lost = 1) {
  const tasks = legacyTaskServer();
  const target = await listening(tasks.http, t);
  const methods: string[] = [];
  const count = (method: string) => methods.filter((sent) => sent === method).length;
  const proxy = createServer((request, response) => {
    const chunks: Buffer[] = [];
    request.on('data', (chunk: Buffer) => chunks.push(chunk));
    request.on('end', () => {
      const body = Buffer.concat(chunks);
      const method = /"method":"([^"]+)"/.exec(body.toString())?.[1] ?? '';
      methods.push(method);
      if (method === 'tasks/result' && count(method) <= lost) {
        lose(response);
        return;
      }
      const up = forward(target, { method: request.method, headers: request.headers, agent: false }, (answer) => {
        response.writeHead(answer.statusCode ?? 502, answer.headers);
        answer.pipe(response);
      });
      response.on('close', () => up.destroy());
      up.end(body);
    });
  });
  proxy.listen(0, '127.0.0.1');
  t.after(() => {
    proxy.closeAllConnections();
    proxy.close();
  });
  await once(proxy, 'listening');
  const source = new McpToolSource(`http://127.0.0.1:${(proxy.address() as AddressInfo).port}/mcp`);
  await source.listTools();
  return { tasks, source, count };
}

for (const [loss, lose] of Object.entries(LOSSES)) {
  test(`a task result lost to ${loss} is asked for again, and the tool runs once`, async (t) => {
    const { tasks, source, count } = await setup(t, lose);
    const call = source.callTool('report', {});
    await tasks.created;
    tasks.finish('The report is ready');
    assert.equal(await call, 'The report is ready');
    assert.equal(count('tasks/result'), 2);
    assert.equal(count('tools/call'), 1);
    assert.equal(tasks.runs(), 1);
  });
}

test('a task result that arrives is asked for once, and nothing is cancelled', async (t) => {
  const { tasks, source, count } = await setup(t, () => {}, 0);
  const call = source.callTool('report', {});
  await tasks.created;
  tasks.finish('The report is ready');
  assert.equal(await call, 'The report is ready');
  await delay(100);
  assert.equal(count('tasks/result'), 1);
  assert.equal(count('notifications/cancelled'), 0);
});

test('Stop between two tries cancels the task once and asks no more', async (t) => {
  const { tasks, source, count } = await setup(t, LOSSES['a gateway 504'], Infinity);
  const stop = new AbortController();
  const call = source.callTool('report', {}, { signal: stop.signal });
  const stopped = assert.rejects(call);
  await tasks.created;
  await delay(1_000);
  stop.abort();
  await stopped;
  const asked = count('tasks/result');
  await delay(1_000);
  assert.equal(count('tasks/result'), asked);
  assert.equal(count('tasks/cancel'), 1);
});

test('a result lost on every try ends as interrupted', async (t) => {
  const { tasks, source, count } = await setup(t, LOSSES['a gateway 504'], Infinity);
  assert.equal(await source.callTool('report', {}), INTERRUPTED);
  assert.equal(count('tasks/result'), 7);
  assert.equal(tasks.runs(), 1);
});
