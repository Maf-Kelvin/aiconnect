// A 2025-11-25 task's `tasks/result` answer is cut while the visitor waits, and the task then finishes on the shop's
// server. The chat should show its result. A played wallet stands for the visitor's AI, and the task server of the
// core tests stands for the shop's, behind a proxy that resets the first `tasks/result` answer.

import { once } from 'node:events';
import { createServer, request as forward } from 'node:http';
import type { AddressInfo } from 'node:net';
import { expect, test } from '@playwright/test';
import type { BrowserContext, Page } from '@playwright/test';
import { legacyTaskServer } from '../../../packages/core/src/mcpTasks/taskServers.testing.ts';

async function listen(server: ReturnType<typeof createServer>) {
  server.listen(0, '127.0.0.1');
  await once(server, 'listening');
  return `http://127.0.0.1:${(server.address() as AddressInfo).port}/mcp`;
}

async function serveShop(context: BrowserContext) {
  const tasks = legacyTaskServer();
  const target = await listen(tasks.http);
  let results = 0;
  let cut = () => {};
  let answering = () => {};
  const resultStarted = new Promise<void>((resolve) => {
    answering = resolve;
  });
  const proxy = createServer((request, response) => {
    const chunks: Buffer[] = [];
    request.on('data', (chunk: Buffer) => chunks.push(chunk));
    request.on('end', () => {
      const body = Buffer.concat(chunks);
      const first = body.includes('"tasks/result"') && (results += 1) === 1;
      const options = { method: request.method, headers: request.headers, agent: false };
      const up = forward(target, options, (answer) => {
        response.writeHead(answer.statusCode ?? 502, answer.headers);
        response.flushHeaders();
        answer.pipe(response);
        if (first) {
          cut = () => {
            answer.unpipe(response);
            response.socket?.destroy();
          };
          answering();
        }
      });
      response.on('close', () => up.destroy());
      up.end(body);
    });
  });
  const url = await listen(proxy);
  await context.route('**/api/mcp', (route) => route.continue({ url }));
  const close = () => {
    for (const server of [proxy, tasks.http]) {
      server.closeAllConnections();
      server.close();
    }
  };
  return { tasks, resultStarted, cut: () => cut(), results: () => results, close };
}

// A connected wallet whose model runs the report, then repeats what it read of it.
async function playWallet(page: Page) {
  await page.addInitScript(() => {
    interface PlayedMessage { role: string; content: unknown }
    const model = 'claude-test';
    Object.assign(window, {
      aiwallet: {
        isAIWallet: true,
        host: 'extension',
        onLink: () => () => undefined,
        request: async (method: string, params: { messages: PlayedMessage[] }, onEvent?: (event: unknown) => void) => {
          if (method === 'status' || method === 'connect') {
            return { connected: true, providerName: 'Claude', model };
          }
          if (method !== 'chat') {
            return {};
          }
          const result = params.messages.find((message) => message.role === 'tool');
          if (!result) {
            const call = { id: 'r1', name: 'report', arguments: {} };
            return { message: { role: 'assistant', content: '', toolCalls: [call] }, finishReason: 'toolCalls', model };
          }
          const ready = String(result.content).includes('REPORT READY');
          const content = ready ? 'Your report is ready.' : 'I could not get your report.';
          onEvent?.({ kind: 'start', providerName: 'Claude', model });
          onEvent?.({ kind: 'text', delta: content });
          return { message: { role: 'assistant', content }, finishReason: 'stop', model };
        },
      },
    });
  });
}

test('a task whose tasks/result answer is cut still shows its result', async ({ page, context }) => {
  test.setTimeout(90_000);
  const shop = await serveShop(context);
  try {
    await playWallet(page);
    await page.goto('/elements.html');
    const chat = page.locator('aiconnect-chat[variant="inline"]');
    await chat.getByRole('textbox', { name: 'Ask a question' }).fill('Make the report');
    await chat.getByRole('button', { name: 'Send' }).click();
    await shop.tasks.created;
    // The server sends its first byte at its first keepalive, about 15 seconds on.
    await shop.resultStarted;
    await page.waitForTimeout(500);
    shop.cut();
    shop.tasks.finish('REPORT READY');
    await expect(chat.locator('.aic-answer').last()).toHaveText('Your report is ready.', { timeout: 15_000 });
  } finally {
    await page.screenshot({ path: 'test-results/task-result-cut.png' });
    console.log('tasks/result requests:', shop.results(), '| tool runs:', shop.tasks.runs());
    shop.close();
  }
});