// A tool call to a server of the 2025-11-25 revision that runs tools as tasks (taskShapes.ts): the server says so in
// its `tasks.requests.tools.call` capability, and each tool whether it may (`optional`) or must (`required`) run as one
// in `execution.taskSupport`. The client asks for a task with the call's `task` field, and the server answers with the
// task in place of the result. The result then comes through `tasks/result`, one request the server answers once the
// task ended. When that answer is lost on its way, the client asks `tasks/result` again for the same task, after the
// delays of a dropped subscription (modernTasks.ts), and never sends the `tools/call` again. The request is not bound
// by the client's 60 seconds, since the task works on with no word sent: it lasts as long as the server keeps the task,
// from the moment the client received it. An error of `tasks/result` is the tool's failure only when the task failed:
// the client reads the task once, and a task the server no longer knows, as a server with sessions forgets the tasks of
// a session that ended, leaves the outcome unknown. The visitor's Stop sends `tasks/cancel`.

import { ProtocolError, StreamableHTTPClientTransport } from '@modelcontextprotocol/client';
import type { Client, RequestOptions, StandardSchemaV1 } from '@modelcontextprotocol/client';
import { eitherSignal } from '../eitherSignal.ts';
import { neverAnswered } from '../neverAnswered.ts';
import { HEALTHY_STREAM_MS, RECONNECT_DELAYS_MS } from './modernTasks.ts';
import { pause } from './taskPolling.ts';
import { createdLegacyTask, isCallToolResult, readTask, stoppedByVisitor } from './taskShapes.ts';
import type { CallOutcome, TaskState, ToolCallParams } from './taskShapes.ts';

// The longest delay a timer of the browser or Node takes, about 24.8 days. A task kept with no time to live is
// awaited that long, which the visitor's Stop or the page's end comes well before.
const LONGEST_WAIT_MS = 2_147_483_647;

// A result the client takes as the server sent it, the task or the tool's own result, which the functions of
// taskShapes.ts then read.
const ANY_RESULT: StandardSchemaV1<unknown, Record<string, unknown>> = {
  '~standard': {
    version: 1,
    vendor: 'aiconnect',
    validate: (value) => (typeof value === 'object' && value !== null
      ? { value: value as Record<string, unknown> }
      : { issues: [{ message: 'Expected an object' }] }),
  },
};

// The SDK's transport, which also says when the stream of a task's `tasks/result` ended. The client's requests take no
// such listener, and the SDK leaves a request whose stream ended with no answer waiting for its timeout.
export class TaskResultTransport extends StreamableHTTPClientTransport {
  private readonly listeners = new Map<string, Set<() => void>>();

  // Calls `ended` when a `tasks/result` stream of the task ends, until the returned function is called.
  onResultStreamEnd(taskId: string, ended: () => void): () => void {
    const listening = this.listeners.get(taskId) ?? new Set();
    this.listeners.set(taskId, listening.add(ended));
    return () => {
      listening.delete(ended);
      if (listening.size === 0) {
        this.listeners.delete(taskId);
      }
    };
  }

  override send(...[message, options]: Parameters<StreamableHTTPClientTransport['send']>): Promise<void> {
    if (Array.isArray(message) || !('method' in message) || message.method !== 'tasks/result') {
      return super.send(message, options);
    }
    const taskId = String(message.params?.taskId);
    return super.send(message, {
      ...options,
      onRequestStreamEnd: () => this.listeners.get(taskId)?.forEach((ended) => ended()),
    });
  }
}

// Whether the server runs `tool` as a task when the client asks: its capability, and the tool's own support.
export function runsAsTask(client: Client, support: string | undefined): boolean {
  const tasks = client.getServerCapabilities()?.tasks as { requests?: { tools?: { call?: unknown } } } | undefined;
  return tasks?.requests?.tools?.call !== undefined && (support === 'optional' || support === 'required');
}

function cancelLegacyTask(client: Client, taskId: string): void {
  client.request({ method: 'tasks/cancel', params: { taskId } }, ANY_RESULT).catch(() => {});
}

// What an error of `tasks/result` means: the failure of a task the server says failed, or an unknown outcome.
async function failureOf(client: Client, taskId: string, error: ProtocolError): Promise<CallOutcome> {
  try {
    const task = readTask(await client.request({ method: 'tasks/get', params: { taskId } }, ANY_RESULT));
    return task?.status === 'failed' ? { error: error.message } : null;
  } catch {
    return null;
  }
}

// One `tasks/result` request: the task's outcome, or 'lost' when no answer of the server reached the client.
async function askResult(client: Client, taskId: string,
  { signal, timeout }: { signal: AbortSignal | undefined; timeout: number }): Promise<CallOutcome | 'lost'> {
  const lost = new AbortController();
  let ending: ReturnType<typeof setTimeout> | undefined;
  // A stream also ends after its answer. The client reads that answer first, so the wait is given up a turn later.
  const stopListening = client.transport instanceof TaskResultTransport
    ? client.transport.onResultStreamEnd(taskId, () => {
      ending = setTimeout(() => lost.abort(), 0);
    })
    : undefined;
  try {
    const options: RequestOptions = { signal: eitherSignal(signal, lost.signal), timeout };
    const result = await client.request({ method: 'tasks/result', params: { taskId } }, ANY_RESULT, options);
    return isCallToolResult(result) ? { result } : null;
  } catch (error) {
    if (signal?.aborted) {
      throw error;
    }
    if (lost.signal.aborted || neverAnswered(error)) {
      return 'lost';
    }
    return error instanceof ProtocolError ? failureOf(client, taskId, error) : null;
  } finally {
    clearTimeout(ending);
    stopListening?.();
  }
}

// The result of the task, as `tasks/result` gives it, or the outcome of a task that failed or that the server no
// longer knows. A wait that ends with no answer leaves the outcome unknown (null), since the task may have acted: so
// does the end of the task's time to live, or an answer lost on every try. A request that stayed open long enough, as
// one a gateway cuts at its own time limit, starts the tries over. The visitor's Stop cancels the task, and a page that
// leaves stops waiting.
export async function legacyResult(client: Client, task: TaskState,
  signal: AbortSignal | undefined): Promise<CallOutcome> {
  const deadline = task.ttlMs === null ? Infinity : Date.now() + task.ttlMs;
  const waiting = signal ?? new AbortController().signal;
  let attempts = 0;
  try {
    for (;;) {
      const asked = Date.now();
      const timeout = Math.min(LONGEST_WAIT_MS, deadline - asked);
      if (timeout <= 0) {
        return null;
      }
      const outcome = await askResult(client, task.taskId, { signal, timeout });
      if (outcome !== 'lost') {
        return outcome;
      }
      attempts = Date.now() - asked >= HEALTHY_STREAM_MS ? 0 : attempts;
      if (attempts >= RECONNECT_DELAYS_MS.length) {
        return null;
      }
      await pause(RECONNECT_DELAYS_MS[attempts], waiting);
      attempts += 1;
    }
  } catch (error) {
    if (signal && stoppedByVisitor(signal)) {
      cancelLegacyTask(client, task.taskId);
    }
    throw error;
  }
}

// Sends the call with a request for a task. The server answers with the task, or with the result at once.
export async function startTask(client: Client, params: ToolCallParams,
  options: RequestOptions): Promise<{ task: TaskState } | CallOutcome> {
  const answer = await client.request({ method: 'tools/call', params: { ...params, task: {} } }, ANY_RESULT, options);
  const task = createdLegacyTask(answer);
  if (task) {
    return { task };
  }
  return isCallToolResult(answer) ? { result: answer } : null;
}
