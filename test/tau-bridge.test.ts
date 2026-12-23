import { test, before, after, beforeEach } from 'node:test';
import assert from 'node:assert/strict';
import fs from 'node:fs';
import os from 'node:os';
import path from 'node:path';
import { WebSocket } from 'ws';
import type { TestContext } from 'node:test';

// Loopback server with an isolated settings tree. The extension reads the
// server's port from TAU_PORT when it connects.
const TMP = fs.mkdtempSync(path.join(os.tmpdir(), 'tau-bridge-test-'));
process.env.TAU_HOST = '127.0.0.1';
process.env.PI_CODING_AGENT_DIR = TMP;
process.env.PI_CODING_AGENT_SESSION_DIR = path.join(TMP, 'sessions');
fs.mkdirSync(process.env.PI_CODING_AGENT_SESSION_DIR, { recursive: true });
delete process.env.TAU_USER;
delete process.env.TAU_PASS;
delete process.env.TAU_BRIDGE_DISABLED;
// The test runner itself may be a Tau RPC child; the bridge is disabled there.
delete process.env.TAU_DISABLED;

const { server, computeUrls, liveManager, handleRpcCommand, _setAuthForTest } = (await import('../bin/tau.js')) as any;
const bridgeModule = await import('../src/pi-extension/tau-bridge.ts') as any;
const tauBridgeExtension = bridgeModule.default as (pi: any) => void;
import type { WebSocket as WsSocket } from 'ws';

type Json = Record<string, any>;

let base = '';
let bridgeUrl = '';

before(async () => {
  _setAuthForTest(false);
  await new Promise<void>((resolve) => {
    server.listen(0, '127.0.0.1', () => {
      const port = server.address().port;
      computeUrls(port);
      process.env.TAU_PORT = String(port);
      base = `http://127.0.0.1:${port}`;
      bridgeUrl = `ws://127.0.0.1:${port}/ws/bridge`;
      resolve();
    });
  });
});

after(async () => {
  for (const session of Array.from(liveManager.sessions.values()) as any[]) {
    try { await session.terminate('test_cleanup'); } catch {}
  }
  liveManager.sessions.clear();
  liveManager.clients.clear();
  await new Promise<void>((resolve) => server.close(() => resolve()));
  fs.rmSync(TMP, { recursive: true, force: true });
});

beforeEach(() => {
  liveManager.sessions.clear();
  liveManager.clients.clear();
});

function waitFor(check: () => boolean, timeoutMs = 3000, label = 'condition'): Promise<void> {
  const deadline = Date.now() + timeoutMs;
  return new Promise((resolve, reject) => {
    const tick = () => {
      if (check()) return resolve();
      if (Date.now() > deadline) return reject(new Error(`timed out waiting for ${label}`));
      setTimeout(tick, 10);
    };
    tick();
  });
}

function stubBrowserClient() {
  const sent: Json[] = [];
  const client = {
    readyState: WebSocket.OPEN,
    sent,
    send(payload: string) { sent.push(JSON.parse(payload)); },
    close() {},
    terminate() {},
    ping() {},
  };
  liveManager.addClient(client);
  return { client, sent };
}

function makeInbox(ws: WsSocket, auto?: (msg: Json) => void) {
  const pending: Json[] = [];
  const waiters: Array<{ pred: (msg: Json) => boolean; resolve: (msg: Json) => void; timer: ReturnType<typeof setTimeout> }> = [];
  ws.on('message', (data: Buffer) => {
    let msg: Json;
    try { msg = JSON.parse(data.toString()); } catch { return; }
    if (auto) auto(msg);
    for (const waiter of [...waiters]) {
      if (!waiter.pred(msg)) continue;
      waiters.splice(waiters.indexOf(waiter), 1);
      clearTimeout(waiter.timer);
      waiter.resolve(msg);
      return;
    }
    pending.push(msg);
  });
  return {
    pending,
    next(pred: (msg: Json) => boolean = () => true, timeoutMs = 3000): Promise<Json> {
      const index = pending.findIndex(pred);
      if (index !== -1) return Promise.resolve(pending.splice(index, 1)[0]);
      return new Promise((resolve, reject) => {
        const waiter = {
          pred,
          resolve,
          timer: setTimeout(() => {
            const at = waiters.indexOf(waiter);
            if (at !== -1) waiters.splice(at, 1);
            reject(new Error('timed out waiting for bridge message'));
          }, timeoutMs),
        };
        waiters.push(waiter);
      });
    },
    send(msg: Json) { ws.send(JSON.stringify(msg)); },
  };
}

function helloFor(overrides: Json = {}): Json {
  return {
    type: 'bridge_hello',
    bridgeVersion: 1,
    pid: process.pid,
    cwd: path.dirname(TMP),
    sessionId: 'pi-session-1',
    sessionFile: null,
    sessionName: 'CLI session',
    model: { provider: 'openai', id: 'gpt-5.5', name: 'GPT-5.5', contextWindow: 128000 },
    thinkingLevel: 'high',
    isStreaming: false,
    contextUsage: { tokens: 100, contextWindow: 128000, percent: 0.08 },
    entries: [],
    ...overrides,
  };
}

async function connectBridge(t: TestContext, hello: Json) {
  const ws = new WebSocket(bridgeUrl);
  await new Promise<void>((resolve, reject) => {
    ws.once('open', () => resolve());
    ws.once('error', reject);
  });
  const inbox = makeInbox(ws, (msg) => {
    // Answer Tau's startup probes with the same state the hello sent.
    if (msg.type === 'get_state') {
      ws.send(JSON.stringify({
        type: 'response', id: msg.id, command: 'get_state', success: true,
        data: { isStreaming: hello.isStreaming },
      }));
    } else if (msg.type === 'get_session_stats') {
      ws.send(JSON.stringify({
        type: 'response', id: msg.id, command: 'get_session_stats', success: true,
        data: { tokens: { input: 1, output: 1, cacheRead: 0, cacheWrite: 0, total: 2 }, cost: 0, contextUsage: hello.contextUsage },
      }));
    }
  });
  t.after(() => { try { ws.terminate(); } catch {} });
  inbox.send(hello);
  const ready = await inbox.next((msg) => msg.type === 'bridge_ready');
  return { ws, inbox, sessionId: String(ready.sessionId) };
}

// ═══════════════════════════════════════
// Server bridge endpoint
// ═══════════════════════════════════════

test('a bridge hello registers an attached live session that browsers can see', async (t: TestContext) => {
  const { sent } = stubBrowserClient();
  const entries = [
    { type: 'message', id: 'u1', parentId: null, timestamp: '2026-01-01T00:00:01.000Z', message: { role: 'user', content: 'first' } },
    { type: 'message', id: 'a1', parentId: 'u1', timestamp: '2026-01-01T00:00:02.000Z', message: { role: 'assistant', content: [{ type: 'text', text: 'reply' }] } },
  ];
  const { inbox, sessionId } = await connectBridge(t, helloFor({ entries }));
  const session = liveManager.get(sessionId);
  assert.ok(session, 'attached session is in the manager');
  const meta = session.metadata();
  assert.equal(meta.attached, true);
  assert.equal(meta.sessionName, 'CLI session');
  assert.equal(meta.thinkingLevel, 'high');
  assert.equal(meta.model.provider, 'openai');
  assert.equal(meta.model.id, 'gpt-5.5');
  assert.equal(session.entries.length, 2);
  await waitFor(() => sent.some((msg) => msg.type === 'live_session_created' && msg.session.id === sessionId));
  assert.equal(sent.find((msg) => msg.type === 'live_session_created')!.session.attached, true);

  inbox.send({ type: 'agent_start' });
  await waitFor(() => session.isStreaming === true);
  inbox.send({ type: 'message_start', message: { role: 'user', content: 'next question' } });
  inbox.send({ type: 'message_start', message: { role: 'assistant', content: [] } });
  inbox.send({ type: 'message_update', assistantMessageEvent: { type: 'text_delta', delta: 'Hel' } });
  await waitFor(() => session.streamingReply?.text === 'Hel');
  inbox.send({ type: 'message_update', assistantMessageEvent: { type: 'text_delta', delta: 'lo' } });
  await waitFor(() => session.streamingReply?.text === 'Hello');
  inbox.send({ type: 'message_end', message: { role: 'assistant', content: [{ type: 'text', text: 'Hello' }] } });
  inbox.send({ type: 'agent_settled', aborted: false });
  await waitFor(() => session.isStreaming === false);
  assert.equal(session.entries.length, 4);
  assert.equal(session.streamingReply, null);
  const events = sent.filter((msg) => msg.type === 'event' && msg.sessionId === sessionId).map((msg) => msg.event.type);
  assert.ok(events.includes('agent_start'));
  assert.ok(events.includes('message_update'));
  assert.ok(events.includes('agent_settled'));
});

test('RPC commands are forwarded to the bridge and replies resolve the caller', async (t: TestContext) => {
  const { sent } = stubBrowserClient();
  const { inbox, sessionId } = await connectBridge(t, helloFor({ sessionFile: null }));
  const session = liveManager.get(sessionId);

  const promptPromise = handleRpcCommand({ type: 'prompt', sessionId, message: 'hello from browser' });
  const promptCmd = await inbox.next((msg) => msg.type === 'prompt');
  assert.equal(promptCmd.message, 'hello from browser');
  assert.equal(typeof promptCmd.id, 'string');
  inbox.send({ type: 'response', id: promptCmd.id, command: 'prompt', success: true, data: { disposition: 'started' } });
  const promptResp = await promptPromise;
  assert.equal(promptResp.success, true);
  assert.equal(promptResp.data.disposition, 'started');

  const renamePromise = handleRpcCommand({ type: 'set_session_name', sessionId, name: 'Renamed CLI session' });
  const renameCmd = await inbox.next((msg) => msg.type === 'set_session_name');
  assert.equal(renameCmd.name, 'Renamed CLI session');
  inbox.send({ type: 'response', id: renameCmd.id, command: 'set_session_name', success: true, data: { sessionName: 'Renamed CLI session' } });
  const renameResp = await renamePromise;
  assert.equal(renameResp.success, true);
  assert.equal(session.sessionName, 'Renamed CLI session');
  await waitFor(() => sent.some((msg) => msg.type === 'event' && msg.event.type === 'session_name' && msg.event.name === 'Renamed CLI session'));

  const deletePromise = fetch(`${base}/api/live-sessions/${encodeURIComponent(sessionId)}`, { method: 'DELETE' });
  const detach = await inbox.next((msg) => msg.type === 'bridge_detach');
  assert.equal(detach.reason, 'closed_by_user');
  assert.equal((await deletePromise).status, 200);
  await waitFor(() => !liveManager.sessions.has(sessionId));
  assert.ok(sent.some((msg) => msg.type === 'live_session_closed' && msg.sessionId === sessionId && msg.reason === 'closed_by_user'));
});

test('a bridge_state message refreshes session metadata and history', async (t: TestContext) => {
  const { sent } = stubBrowserClient();
  const { inbox, sessionId } = await connectBridge(t, helloFor({ entries: [{ type: 'message', id: 'old', parentId: null, message: { role: 'user', content: 'old' } }] }));
  const session = liveManager.get(sessionId);
  const epochBefore = session.historyEpoch;
  inbox.send({
    type: 'bridge_state',
    state: {
      cwd: '/tmp/other-project',
      sessionFile: null,
      sessionName: 'Switched session',
      model: { provider: 'anthropic', id: 'claude-sonnet-4' },
      thinkingLevel: 'low',
      isStreaming: true,
      entries: [
        { type: 'message', id: 'n1', parentId: null, message: { role: 'user', content: 'new branch' } },
        { type: 'message', id: 'n2', parentId: 'n1', message: { role: 'assistant', content: [{ type: 'text', text: 'ok' }] } },
      ],
    },
  });
  await waitFor(() => session.sessionName === 'Switched session' && session.entries.length === 2, 3000, 'bridge state refresh');
  assert.equal(session.cwd, path.resolve('/tmp/other-project'));
  assert.equal(session.thinkingLevel, 'low');
  assert.equal(session.isStreaming, true);
  assert.equal(session.model.provider, 'anthropic');
  assert.ok(session.historyEpoch > epochBefore);
  const snapshot = sent.find((msg) => msg.type === 'live_session_snapshot' && msg.sessionId === sessionId);
  assert.ok(snapshot, 'browser receives a fresh snapshot');
  assert.equal(snapshot.entries.length, 2);
  assert.ok(sent.some((msg) => msg.type === 'live_session_updated' && msg.session.id === sessionId && msg.session.sessionName === 'Switched session'));
});

test('closing the bridge connection removes the attached session as disconnected', async (t: TestContext) => {
  const { sent } = stubBrowserClient();
  const { ws, sessionId } = await connectBridge(t, helloFor());
  ws.close();
  await waitFor(() => !liveManager.sessions.has(sessionId));
  assert.ok(sent.some((msg) => msg.type === 'live_session_closed' && msg.sessionId === sessionId && msg.reason === 'bridge_disconnected'));
});

// ═══════════════════════════════════════
// Extension against a real Tau server (fake Pi runtime, no TUI process)
// ═══════════════════════════════════════

function buildTree(entries: Json[]): Json[] {
  const nodes = new Map<string, Json>();
  for (const entry of entries) nodes.set(entry.id, { entry, children: [] });
  const roots: Json[] = [];
  for (const node of nodes.values()) {
    const parentId = node.entry.parentId;
    if (parentId && nodes.has(parentId)) nodes.get(parentId)!.children.push(node);
    else roots.push(node);
  }
  return roots;
}

function makeFakePi() {
  const state = {
    sessionFile: path.join(TMP, 'sessions', 'fake-cli.jsonl'),
    sessionName: null as string | null,
    model: { provider: 'openai', id: 'gpt-5.5', name: 'GPT-5.5', reasoning: true, contextWindow: 128000, maxTokens: 16000 } as Json | null,
    thinkingLevel: 'off',
    streaming: false,
    entries: [
      { type: 'message', id: 'u1', parentId: null, timestamp: '2026-01-01T00:00:01.000Z', message: { role: 'user', content: 'first' } },
      { type: 'message', id: 'a1', parentId: 'u1', timestamp: '2026-01-01T00:00:02.000Z', message: { role: 'assistant', content: [{ type: 'text', text: 'reply' }] } },
      { type: 'message', id: 'u2', parentId: 'a1', timestamp: '2026-01-01T00:00:03.000Z', message: { role: 'user', content: 'second' } },
      { type: 'message', id: 'a2', parentId: 'u2', timestamp: '2026-01-01T00:00:04.000Z', message: { role: 'assistant', content: [{ type: 'text', text: 'ok' }] } },
    ] as Json[],
    leafId: 'a2' as string | null,
  };
  const handlers = new Map<string, Array<(event: Json, ctx: any) => any>>();
  const commands = new Map<string, Json>();
  const calls = {
    sent: [] as Json[],
    aborts: 0,
    compacts: [] as Json[],
    names: [] as string[],
    thinking: [] as string[],
    models: [] as Json[],
    entries: [] as Json[],
  };

  const emit = (name: string, event: Json, ctx: any) => {
    for (const handler of handlers.get(name) || []) {
      void handler({ ...event, type: name }, ctx);
    }
  };

  const sessionManager = {
    getCwd: () => TMP,
    getSessionFile: () => state.sessionFile,
    getSessionId: () => 'fake-pi-session',
    getSessionName: () => state.sessionName,
    getLeafId: () => state.leafId,
    getEntry: (id: string) => state.entries.find((entry) => entry.id === id),
    getEntries: () => [...state.entries],
    getTree: () => buildTree(state.entries),
    getBranch: () => {
      const out: Json[] = [];
      let id: string | null = state.leafId;
      while (id) {
        const entry = state.entries.find((item) => item.id === id);
        if (!entry) break;
        out.unshift(entry);
        id = entry.parentId;
      }
      return out;
    },
  };

  const ctx: Json = {
    mode: 'tui',
    cwd: TMP,
    sessionManager,
    model: state.model,
    thinkingLevel: state.thinkingLevel,
    scopedModels: [],
    modelRegistry: {
      find: (provider: string, id: string) => [state.model, { provider: 'anthropic', id: 'claude-sonnet-4', name: 'Claude', reasoning: false, contextWindow: 200000 }].find((model) => model && model.provider === provider && model.id === id) || null,
      getAvailable: () => (state.model ? [state.model, { provider: 'anthropic', id: 'claude-sonnet-4', name: 'Claude' }] : []),
    },
    isIdle: () => !state.streaming,
    hasPendingMessages: () => false,
    getContextUsage: () => ({ tokens: 100, contextWindow: 128000, percent: 0.08 }),
    ui: { notify: (message: string, type: string) => calls.entries.push({ type: 'notify', message, level: type }) },
    compact: (options: Json) => { calls.compacts.push(options); },
    abort: () => { calls.aborts++; state.streaming = false; },
  };
  const commandCtx: Json = {
    ...ctx,
    navigateTree: async (targetId: string) => {
      const target = state.entries.find((entry) => entry.id === targetId);
      if (!target) throw new Error(`Entry ${targetId} not found`);
      const previous = state.leafId;
      const isUser = target.type === 'message' && target.message?.role === 'user';
      state.leafId = isUser ? target.parentId : target.id;
      emit('session_tree', { newLeafId: state.leafId, oldLeafId: previous, fromExtension: true }, ctx);
      return { cancelled: false };
    },
  };

  const executeCommand = (text: string) => {
    if (!text.startsWith('/')) return false;
    const space = text.indexOf(' ');
    const name = space === -1 ? text.slice(1) : text.slice(1, space);
    const args = space === -1 ? '' : text.slice(space + 1);
    const command = commands.get(name);
    if (!command) return false;
    queueMicrotask(() => { void command.handler(args, commandCtx); });
    return true;
  };

  const pi: Json = {
    on(event: string, handler: (event: Json, ctx: any) => any) {
      const list = handlers.get(event) || [];
      list.push(handler);
      handlers.set(event, list);
      return () => {};
    },
    registerCommand(name: string, options: Json) { commands.set(name, options); },
    getCommands: () => [
      { name: 'tau-tree-navigate', description: 'internal', source: 'extension' },
      { name: 'tau-mirror', description: 'mirror', source: 'extension' },
      { name: 'review', description: 'Review changes', source: 'prompt' },
      { name: 'skill:tdd', description: 'Test first', source: 'skill' },
    ],
    sendUserMessage(content: Json, options: Json) {
      calls.sent.push({ content, options });
      if (typeof content === 'string') executeCommand(content);
    },
    getSessionName: () => state.sessionName,
    setSessionName(name: string) {
      calls.names.push(name);
      state.sessionName = name;
      emit('session_info_changed', { name }, ctx);
    },
    appendEntry(customType: string, data?: Json) {
      const id = `m${state.entries.length + 1}`;
      state.entries.push({ type: 'custom', customType, data, id, parentId: state.leafId, timestamp: new Date().toISOString() });
      state.leafId = id;
    },
    setModel: async (model: Json) => { calls.models.push(model); state.model = model; ctx.model = model; return true; },
    getThinkingLevel: () => state.thinkingLevel,
    setThinkingLevel: (level: string) => { calls.thinking.push(level); state.thinkingLevel = level; ctx.thinkingLevel = level; },
    getSettings: () => ({ compaction: { enabled: true } }),
    getModel: () => state.model,
  };

  tauBridgeExtension(pi);
  return { pi, ctx, commandCtx, state, handlers, commands, calls, emit };
}

async function startHarness(t: TestContext) {
  const harness = makeFakePi();
  t.after(async () => {
    harness.emit('session_shutdown', {}, harness.ctx);
    await waitFor(() => liveManager.sessions.size === 0, 1000, 'bridge close').catch(() => {});
  });
  harness.emit('session_start', { reason: 'startup' }, harness.ctx);
  await waitFor(() => liveManager.sessions.size === 1, 3000, 'Tau to attach the mirrored session');
  const session = Array.from(liveManager.sessions.values())[0] as any;
  await waitFor(() => session.contextUsage !== null, 3000, 'startup state probe');
  return { ...harness, session, sessionId: session.id };
}

test('the extension mirrors a fake Pi TUI session and answers browser commands', async (t: TestContext) => {
  const { sent } = stubBrowserClient();
  const harness = await startHarness(t);
  const { session, sessionId, calls, state, ctx, emit } = harness;

  // Hello data and startup probe populated the live session.
  assert.equal(session.metadata().attached, true);
  assert.equal(session.cwd, TMP);
  assert.equal(session.sessionFile, state.sessionFile);
  assert.equal(session.model.provider, 'openai');
  assert.equal(session.model.id, 'gpt-5.5');
  assert.deepEqual(session.entries.map((entry: Json) => entry.id), ['u1', 'a1', 'u2', 'a2']);
  await waitFor(() => sent.some((msg) => msg.type === 'live_session_created' && msg.session.id === sessionId));

  // Commands from the browser reach the Pi API.
  const commandNames = (await handleRpcCommand({ type: 'get_commands', sessionId })).data.commands.map((cmd: Json) => cmd.name);
  assert.deepEqual(commandNames, ['review', 'skill:tdd'], 'tau internal commands stay hidden from the browser');

  const promptResp = await handleRpcCommand({ type: 'prompt', sessionId, message: 'make a change' });
  assert.equal(promptResp.success, true);
  assert.equal(calls.sent.at(-1)!.content, 'make a change');
  assert.equal(calls.sent.at(-1)!.options.expandPromptTemplates, true);

  const renameResp = await handleRpcCommand({ type: 'set_session_name', sessionId, name: 'CLI title' });
  assert.equal(renameResp.success, true);
  assert.deepEqual(calls.names, ['CLI title']);
  assert.equal(session.sessionName, 'CLI title');

  const modelResp = await handleRpcCommand({ type: 'set_model', sessionId, provider: 'anthropic', modelId: 'claude-sonnet-4' });
  assert.equal(modelResp.success, true);
  assert.equal(modelResp.data.provider, 'anthropic');
  assert.equal(calls.models.at(-1)!.id, 'claude-sonnet-4');
  assert.equal(session.model.id, 'claude-sonnet-4');

  // Put the model back to a known reasoning model before cycling thinking.
  state.model = { provider: 'openai', id: 'gpt-5.5', reasoning: true, contextWindow: 128000 };
  ctx.model = state.model;
  const cycleResp = await handleRpcCommand({ type: 'cycle_thinking_level', sessionId });
  assert.equal(cycleResp.success, true);
  assert.equal(cycleResp.data.level, 'minimal');
  assert.equal(calls.thinking.at(-1), 'minimal');

  // Tree navigation in the CLI sends a fresh active branch to Tau.
  state.leafId = 'a1';
  emit('session_tree', { newLeafId: 'a1', oldLeafId: 'a2', fromExtension: false }, ctx);
  await waitFor(() => session.entries.length === 2 && session.entries.at(-1)?.id === 'a1', 3000, 'CLI tree move refresh');

  // Pi events stream to the browser as wire-shaped records.
  state.streaming = true;
  emit('agent_start', {}, ctx);
  emit('turn_start', { turnIndex: 0, timestamp: 1 }, ctx);
  emit('message_start', { message: { role: 'assistant', content: [] } }, ctx);
  emit('message_update', { message: { role: 'assistant', usage: { input: 1 } }, assistantMessageEvent: { type: 'text_delta', contentIndex: 0, delta: 'Hi', partial: { role: 'assistant', content: [] } } }, ctx);
  emit('message_end', { message: { role: 'assistant', content: [{ type: 'text', text: 'Hi' }] } }, ctx);
  state.streaming = false;
  emit('agent_settled', { aborted: false }, ctx);
  await waitFor(() => sent.some((msg) => msg.type === 'event' && msg.sessionId === sessionId && msg.event.type === 'message_update'));
  const update = sent.find((msg) => msg.type === 'event' && msg.event.type === 'message_update')!.event;
  assert.equal(update.assistantMessageEvent.delta, 'Hi');
  assert.equal('partial' in update.assistantMessageEvent, false);
  await waitFor(() => session.isStreaming === false);

  // Abort reaches the Pi context and succeeds once idle.
  state.streaming = true;
  emit('agent_start', {}, ctx);
  await waitFor(() => session.isStreaming === true);
  const abortResp = await handleRpcCommand({ type: 'abort', sessionId });
  assert.equal(abortResp.success, true);
  assert.ok(calls.aborts >= 1);

  // Compact is answered when Pi reports the finished compaction.
  const compactPromise = handleRpcCommand({ type: 'compact', sessionId, customInstructions: 'keep API notes' });
  await waitFor(() => calls.compacts.length === 1);
  assert.equal(calls.compacts[0].customInstructions, 'keep API notes');
  emit('session_before_compact', { reason: 'manual' }, ctx);
  emit('session_compact', {
    reason: 'manual',
    compactionEntry: { summary: 'short summary', firstKeptEntryId: 'a2', tokensBefore: 500 },
    willRetry: false,
  }, ctx);
  const compactResp = await compactPromise;
  assert.equal(compactResp.success, true);
  assert.equal(compactResp.data.summary, 'short summary');
  assert.ok(sent.some((msg) => msg.type === 'event' && msg.event.type === 'compaction_start'));
  assert.ok(sent.some((msg) => msg.type === 'event' && msg.event.type === 'compaction_end'));

  // Session shutdown closes the bridge and removes the attached session.
  emit('session_shutdown', {}, ctx);
  await waitFor(() => !liveManager.sessions.has(sessionId));
});

test('the extension leaves extension dialogs and auto-compaction to the Pi CLI', async (t: TestContext) => {
  const harness = await startHarness(t);
  const { sessionId } = harness;
  const autoResp = await handleRpcCommand({ type: 'set_auto_compaction', sessionId, enabled: false });
  assert.equal(autoResp.success, false);
  assert.match(autoResp.error, /controlled by the Pi CLI session/i);
});

test('navigate_tree drives the extension command through the prompt path', async (t: TestContext) => {
  const harness = await startHarness(t);
  const { session, sessionId, state } = harness;
  // Wait for startup probes so the session is idle before navigating.
  const resp = await handleRpcCommand({ type: 'navigate_tree', sessionId, entryId: 'a1' });
  assert.equal(resp.success, true);
  assert.equal(resp.editorText, undefined);
  assert.equal(state.leafId, 'm5');
  const marker = state.entries.find((entry) => entry.id === 'm5')!;
  assert.equal(marker.type, 'custom');
  assert.equal(marker.customType, 'tau:navigate-tree');
  assert.equal(marker.parentId, 'a1');
  await waitFor(() => session.entries.length === 3);
  assert.deepEqual(session.entries.map((entry: Json) => entry.id), ['u1', 'a1', 'm5']);
});
