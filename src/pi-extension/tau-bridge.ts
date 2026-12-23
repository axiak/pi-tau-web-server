/*
 * Mirrors a live interactive Pi CLI session in a running Tau web server.
 *
 * The extension runs inside Pi's TUI process. It connects to Tau's
 * `/ws/bridge` endpoint and speaks the same JSON record protocol Pi's RPC
 * mode uses: Tau sends RPC commands (prompt, abort, compact, get_state, ...)
 * and this extension answers through the in-process extension API; ordinary
 * session events stream back and appear in the browser like any other live
 * Tau tab.
 *
 * The extension is disabled inside Tau's own `pi --mode rpc` children, which
 * start with TAU_DISABLED=1. Loading it in another Pi mode (print, json, rpc)
 * does nothing.
 *
 * Extension UI dialogs (confirm/select/input) remain in the terminal UI:
 * Pi's extension API does not let one extension intercept another
 * extension's dialogs.
 */

import fs from 'node:fs';
import os from 'node:os';
import path from 'node:path';
import { WebSocket } from 'ws';

type ExtensionAPI = import('@earendil-works/pi-coding-agent', { with: { 'resolution-mode': 'import' } }).ExtensionAPI;
type ExtensionContext = import('@earendil-works/pi-coding-agent', { with: { 'resolution-mode': 'import' } }).ExtensionContext;
type Json = Record<string, any>;

/** Slash command that shows or changes the mirror connection in the CLI. */
export const BRIDGE_COMMAND = 'tau-mirror';

/** Keep in sync with src/pi-extension/tau-tree.ts and src/server/tree.ts. */
export const NAVIGATE_COMMAND = 'tau-tree-navigate';
export const NAVIGATION_MARKER_TYPE = 'tau:navigate-tree';

const EXTENDED_THINKING_LEVELS = ['off', 'minimal', 'low', 'medium', 'high', 'xhigh', 'max'];

export type BridgeConfig = { url: string; user: string; pass: string };

/** Where to reach Tau and which Basic credentials to present, if any. */
export function readBridgeConfig(env: NodeJS.ProcessEnv = process.env, home: string = os.homedir()): BridgeConfig {
  const agentDir = env.PI_CODING_AGENT_DIR || path.join(home, '.pi', 'agent');
  let tau: Json = {};
  try {
    tau = JSON.parse(fs.readFileSync(path.join(agentDir, 'settings.json'), 'utf8')).tau || {};
  } catch {}
  const configuredHost = env.TAU_HOST || tau.host || '127.0.0.1';
  const host = !configuredHost || configuredHost === '0.0.0.0' || configuredHost === '::' ? '127.0.0.1' : String(configuredHost);
  const hostPart = host.includes(':') && !host.startsWith('[') ? `[${host}]` : host;
  const port = env.TAU_PORT || tau.port || '3001';
  const url = env.TAU_BRIDGE_URL || `ws://${hostPart}:${port}/ws/bridge`;
  return {
    url,
    user: env.TAU_USER || tau.user || '',
    pass: env.TAU_PASS || tau.pass || '',
  };
}

/** Entries on the active branch, oldest first, matching Tau's tree history view. */
export function activeEntries(ctx: ExtensionContext): Json[] {
  const sm = ctx.sessionManager;
  const entries: Json[] = [];
  const seen = new Set<string>();
  let id = sm.getLeafId();
  while (id && !seen.has(id)) {
    seen.add(id);
    const entry = sm.getEntry(id) as Json | undefined;
    if (!entry) break;
    entries.push(entry);
    id = typeof entry.parentId === 'string' ? entry.parentId : null;
  }
  return entries.reverse();
}

/** Strip cumulative snapshots from a streaming update, as Pi's RPC wire does. */
export function toWireAssistantEvent(event: Json | undefined): Json | undefined {
  if (!event || typeof event !== 'object') return undefined;
  const { partial, ...rest } = event;
  if (event.type === 'toolcall_start' && partial && Array.isArray(partial.content)) {
    const block = partial.content[event.contentIndex] as Json | undefined;
    if (block?.type === 'toolCall') return { ...rest, id: block.id, toolName: block.name };
  }
  return rest;
}

/** Thinking levels the current model accepts, mirroring Pi's own list. */
export function supportedThinkingLevels(model: Json | undefined): string[] {
  if (!model?.reasoning) return ['off'];
  return EXTENDED_THINKING_LEVELS.filter((level) => {
    const mapped = model.thinkingLevelMap?.[level];
    if (mapped === null) return false;
    if (level === 'xhigh' || level === 'max') return mapped !== undefined;
    return true;
  });
}

function contentForPi(message: string, images: unknown): string | Json[] {
  const list = Array.isArray(images)
    ? images.filter((img): img is Json => !!img && typeof img === 'object' && (img as Json).type === 'image' && typeof (img as Json).data === 'string')
    : [];
  if (!list.length) return message;
  const parts: Json[] = [];
  if (message) parts.push({ type: 'text', text: message });
  parts.push(...list);
  return parts;
}

function slashCommandOf(message: string): string | null {
  const trimmed = message.trim();
  if (!trimmed.startsWith('/')) return null;
  const space = trimmed.search(/\s/);
  return (space === -1 ? trimmed.slice(1) : trimmed.slice(1, space)) || null;
}

function isNavigateCommand(message: string): boolean {
  const trimmed = message.trim();
  if (!trimmed.startsWith(`/${NAVIGATE_COMMAND}`)) return false;
  const rest = trimmed.slice(NAVIGATE_COMMAND.length + 1);
  return rest.length === 0 || /^\s/.test(rest);
}

export default function tauBridgeExtension(pi: ExtensionAPI) {
  if (process.env.TAU_DISABLED === '1' || process.env.TAU_BRIDGE_DISABLED === '1') return;

  let ctxRef: ExtensionContext | null = null;
  let ws: WebSocket | null = null;
  let bridgeReady = false;
  let desired = false;
  let starting = false;
  let stopped = false;
  let reconnectTimer: ReturnType<typeof setTimeout> | null = null;
  let reconnectAttempt = 0;
  let assignedSessionId: string | null = null;
  let compactionActive = false;
  let navInFlight = false;
  let navWaiter: (() => void) | null = null;
  let pendingCompact: { socket: WebSocket; id?: string } | null = null;
  let authNoticeShown = false;
  const pendingEvents: Json[] = [];

  const api = pi as unknown as Json;

  function sendRaw(socket: WebSocket, payload: Json) {
    if (socket.readyState !== WebSocket.OPEN) return;
    try { socket.send(JSON.stringify(payload)); } catch {}
  }

  function sendEvent(event: Json) {
    if (!ws || ws.readyState !== WebSocket.OPEN) return;
    if (!bridgeReady) {
      pendingEvents.push(event);
      if (pendingEvents.length > 500) pendingEvents.splice(0, pendingEvents.length - 500);
      return;
    }
    sendRaw(ws, event);
  }

  function sendControl(message: Json) {
    if (!ws || ws.readyState !== WebSocket.OPEN || !bridgeReady) return;
    sendRaw(ws, message);
  }

  function respond(socket: WebSocket, id: unknown, command: string, success: boolean, data?: unknown, errorText?: string) {
    const payload: Json = { type: 'response', command, success };
    if (id !== undefined) payload.id = id;
    if (success) {
      if (data !== undefined) payload.data = data;
    } else {
      payload.error = errorText || 'Command failed';
    }
    sendRaw(socket, payload);
  }

  function sessionState(ctx: ExtensionContext): Json {
    const sm = ctx.sessionManager;
    const model = ctx.model || null;
    return {
      cwd: sm.getCwd() || ctx.cwd,
      sessionId: sm.getSessionId() ?? null,
      sessionFile: sm.getSessionFile() ?? null,
      sessionName: sm.getSessionName() ?? api.getSessionName?.() ?? null,
      model,
      thinkingLevel: api.getThinkingLevel?.() ?? ctx.thinkingLevel ?? 'off',
      isStreaming: !ctx.isIdle(),
      contextUsage: ctx.getContextUsage() ?? null,
      entries: activeEntries(ctx),
    };
  }

  function helloMessage(ctx: ExtensionContext): Json {
    return { type: 'bridge_hello', bridgeVersion: 1, pid: process.pid, ...sessionState(ctx) };
  }

  function connect() {
    if (stopped || !desired || ws) return;
    const config = readBridgeConfig();
    const options: Json = {};
    if (config.user || config.pass) {
      options.headers = { Authorization: `Basic ${Buffer.from(`${config.user}:${config.pass}`).toString('base64')}` };
    }
    let socket: WebSocket;
    try {
      socket = new WebSocket(config.url, options);
    } catch {
      scheduleReconnect();
      return;
    }
    ws = socket;
    bridgeReady = false;
    assignedSessionId = null;
    let authFailed = false;

    socket.on('open', () => {
      if (ws !== socket) { try { socket.close(); } catch {} return; }
      reconnectAttempt = 0;
      if (!ctxRef) return;
      sendRaw(socket, helloMessage(ctxRef));
    });
    socket.on('message', (data: Buffer) => {
      if (ws !== socket) return;
      handleSocketMessage(socket, data.toString());
    });
    socket.on('unexpected-response', (_req: unknown, res: Json) => {
      try { res?.resume?.(); } catch {}
      authFailed = res?.statusCode === 401;
      if (authFailed && !authNoticeShown) {
        authNoticeShown = true;
        try { ctxRef?.ui.notify('Tau mirror: Pi CLI login was rejected. Check tau.user and tau.pass in settings.json.', 'warning'); } catch {}
      }
      try { socket.terminate(); } catch {}
      if (ws === socket) {
        ws = null;
        bridgeReady = false;
        pendingEvents.length = 0;
        if (authFailed) desired = false;
        else scheduleReconnect();
      }
    });
    socket.on('error', () => { /* close follows */ });
    socket.on('close', () => {
      if (ws === socket) ws = null;
      bridgeReady = false;
      assignedSessionId = null;
      pendingEvents.length = 0;
      if (pendingCompact && pendingCompact.socket === socket) pendingCompact = null;
      if (navWaiter) { const waiter = navWaiter; navWaiter = null; waiter(); }
      if (authFailed) { desired = false; return; }
      scheduleReconnect();
    });
  }

  function scheduleReconnect() {
    if (stopped || !desired || reconnectTimer) return;
    const delay = Math.min(15000, 1000 * 2 ** Math.min(reconnectAttempt, 4));
    reconnectAttempt++;
    reconnectTimer = setTimeout(() => {
      reconnectTimer = null;
      connect();
    }, delay);
    reconnectTimer.unref?.();
  }

  function closeSocket() {
    if (reconnectTimer) {
      clearTimeout(reconnectTimer);
      reconnectTimer = null;
    }
    const socket = ws;
    ws = null;
    bridgeReady = false;
    assignedSessionId = null;
    pendingEvents.length = 0;
    if (socket) {
      try { socket.removeAllListeners(); } catch {}
      try { socket.close(); } catch {}
    }
  }

  function sendBridgeState() {
    if (!ctxRef) return;
    sendControl({ type: 'bridge_state', state: sessionState(ctxRef) });
  }

  function finishNav() {
    const waiter = navWaiter;
    navWaiter = null;
    if (waiter) waiter();
  }

  function finishCompactSuccess(result: unknown) {
    const pending = pendingCompact;
    pendingCompact = null;
    if (pending) respond(pending.socket, pending.id, 'compact', true, result);
  }

  function finishCompactError(message: string) {
    const pending = pendingCompact;
    pendingCompact = null;
    if (pending) respond(pending.socket, pending.id, 'compact', false, undefined, message);
  }

  function handleSocketMessage(socket: WebSocket, raw: string) {
    let msg: Json;
    try {
      msg = JSON.parse(raw);
    } catch {
      return;
    }
    if (!msg || typeof msg !== 'object') return;
    if (msg.type === 'bridge_ready') {
      bridgeReady = true;
      assignedSessionId = typeof msg.sessionId === 'string' ? msg.sessionId : null;
      for (const event of pendingEvents.splice(0)) sendRaw(socket, event);
      return;
    }
    if (msg.type === 'bridge_detach') {
      const reason = String(msg.reason || '');
      if (reason === 'closed_by_user' || reason === 'replaced' || reason === 'replaced_by_bridge') desired = false;
      return;
    }
    if (msg.type === 'bridge_error') return;
    if (msg.type === 'response') return;
    void handleCommand(socket, msg).catch((e) => {
      respond(socket, msg.id, String(msg.type || 'unknown'), false, undefined, e instanceof Error ? e.message : String(e));
    });
  }

  async function handleCommand(socket: WebSocket, msg: Json) {
    const command = String(msg.type || '');
    const id = msg.id;
    const ctx = ctxRef;
    if (command === 'compact') {
      if (!ctx) throw new Error('Pi session is not ready');
      if (pendingCompact || compactionActive) throw new Error('Compaction is already running.');
      if (!ctx.isIdle()) throw new Error('Wait for the reply to finish, or stop it first.');
      pendingCompact = { socket, id };
      compactionActive = true;
      try {
        ctx.compact({
          ...(typeof msg.customInstructions === 'string' ? { customInstructions: msg.customInstructions } : {}),
          onComplete: (result) => finishCompactSuccess(result),
          onError: (error) => finishCompactError(error.message),
        });
      } catch (e) {
        compactionActive = false;
        finishCompactError(e instanceof Error ? e.message : String(e));
      }
      return;
    }
    if (!ctx) throw new Error('Pi session is not ready');

    switch (command) {
      case 'get_state': {
        const model = ctx.model || null;
        respond(socket, id, command, true, {
          model,
          thinkingLevel: api.getThinkingLevel?.() ?? ctx.thinkingLevel ?? 'off',
          isStreaming: !ctx.isIdle(),
          isCompacting: compactionActive,
          steeringMode: 'all',
          followUpMode: 'one-at-a-time',
          sessionFile: ctx.sessionManager.getSessionFile(),
          sessionId: ctx.sessionManager.getSessionId(),
          sessionName: ctx.sessionManager.getSessionName() ?? api.getSessionName?.() ?? undefined,
          autoCompactionEnabled: api.getSettings?.()?.compaction?.enabled ?? true,
          messageCount: activeEntries(ctx).length,
          pendingMessageCount: ctx.hasPendingMessages() ? 1 : 0,
          contextUsage: ctx.getContextUsage() ?? null,
        });
        return;
      }
      case 'get_session_stats': {
        respond(socket, id, command, true, sessionStats(ctx));
        return;
      }
      case 'get_tree': {
        respond(socket, id, command, true, {
          tree: ctx.sessionManager.getTree(),
          leafId: ctx.sessionManager.getLeafId(),
        });
        return;
      }
      case 'get_entries': {
        let entries = ctx.sessionManager.getEntries() as Json[];
        if (typeof msg.since === 'string') {
          const sinceIndex = entries.findIndex((entry) => entry.id === msg.since);
          if (sinceIndex === -1) throw new Error(`Entry not found: ${msg.since}`);
          entries = entries.slice(sinceIndex + 1);
        }
        respond(socket, id, command, true, { entries, leafId: ctx.sessionManager.getLeafId() });
        return;
      }
      case 'get_commands': {
        const commands = (api.getCommands?.() || []) as Json[];
        respond(socket, id, command, true, {
          commands: commands
            .filter((entry) => entry.name !== BRIDGE_COMMAND)
            .map((entry) => ({
              name: entry.name,
              description: entry.description,
              source: entry.source,
              ...(entry.sourceInfo ? { sourceInfo: entry.sourceInfo } : {}),
            })),
        });
        return;
      }
      case 'set_session_name': {
        const name = String(msg.name || '').trim();
        if (!name) throw new Error('Name cannot be empty');
        api.setSessionName(name);
        respond(socket, id, command, true, { sessionName: name });
        return;
      }
      case 'set_model': {
        const provider = String(msg.provider || '');
        const modelId = String(msg.modelId || '');
        const model = ctx.modelRegistry?.find?.(provider, modelId);
        if (!model) throw new Error(`Model not found: ${provider}/${modelId}`);
        const ok = await api.setModel(model);
        if (ok === false) throw new Error(`Authentication is not configured for ${provider}/${modelId}`);
        respond(socket, id, command, true, model);
        return;
      }
      case 'cycle_model': {
        const scoped = (ctx.scopedModels || []).map((entry) => entry.model).filter(Boolean) as Json[];
        const candidates = scoped.length ? scoped : ((ctx.modelRegistry?.getAvailable?.() || []) as Json[]);
        if (candidates.length <= 1) {
          respond(socket, id, command, true, null);
          return;
        }
        const current = ctx.model;
        const currentIndex = candidates.findIndex((model) => model.provider === current?.provider && model.id === current?.id);
        const next = candidates[(currentIndex + 1) % candidates.length];
        const ok = await api.setModel(next);
        if (ok === false) throw new Error(`Authentication is not configured for ${next.provider}/${next.id}`);
        respond(socket, id, command, true, {
          model: next,
          thinkingLevel: api.getThinkingLevel?.() ?? ctx.thinkingLevel ?? 'off',
          isScoped: scoped.length > 0,
        });
        return;
      }
      case 'set_thinking_level': {
        const level = String(msg.level || 'off');
        api.setThinkingLevel(level);
        respond(socket, id, command, true);
        return;
      }
      case 'cycle_thinking_level': {
        const levels = supportedThinkingLevels(ctx.model as Json | undefined);
        if (levels.length <= 1) {
          respond(socket, id, command, true, null);
          return;
        }
        const current = api.getThinkingLevel?.() ?? 'off';
        const next = levels[(levels.indexOf(current) + 1) % levels.length];
        api.setThinkingLevel(next);
        respond(socket, id, command, true, { level: next });
        return;
      }
      case 'set_auto_compaction': {
        throw new Error('Auto-compaction is controlled by the Pi CLI session and cannot be changed from Tau while mirrored.');
      }
      case 'abort': {
        ctx.abort();
        const deadline = Date.now() + 5000;
        while (!ctx.isIdle() && Date.now() < deadline) {
          await new Promise((resolve) => setTimeout(resolve, 25));
        }
        respond(socket, id, command, true);
        return;
      }
      case 'prompt': {
        await handlePrompt(socket, msg, ctx);
        return;
      }
      case 'steer': {
        const message = typeof msg.message === 'string' ? msg.message : '';
        api.sendUserMessage(contentForPi(message, msg.images), { deliverAs: 'steer', expandPromptTemplates: true });
        respond(socket, id, command, true, { disposition: ctx.isIdle() ? 'started' : 'queued' });
        return;
      }
      case 'follow_up': {
        const message = typeof msg.message === 'string' ? msg.message : '';
        api.sendUserMessage(contentForPi(message, msg.images), { deliverAs: 'followUp', expandPromptTemplates: true });
        respond(socket, id, command, true, { disposition: ctx.isIdle() ? 'started' : 'queued' });
        return;
      }
      case 'extension_ui_response': {
        throw new Error('No pending dialog in the mirrored Pi CLI session');
      }
      default:
        throw new Error(`Unknown command: ${command}`);
    }
  }

  async function handlePrompt(socket: WebSocket, msg: Json, ctx: ExtensionContext) {
    const command = 'prompt';
    const message = typeof msg.message === 'string' ? msg.message : '';
    const images = msg.images;
    const trimmed = message.trim();
    if (!ctx.model) throw new Error('No model is selected in the Pi CLI session');

    if (isNavigateCommand(message)) {
      const wait = new Promise<void>((resolve) => {
        navWaiter = () => resolve();
      });
      navInFlight = true;
      const timer = setTimeout(() => finishNav(), 15000);
      try {
        api.sendUserMessage(trimmed, { expandPromptTemplates: true });
        await wait;
      } finally {
        clearTimeout(timer);
        navInFlight = false;
        navWaiter = null;
        respond(socket, msg.id, command, true, { disposition: 'handled' });
      }
      return;
    }

    const name = slashCommandOf(trimmed);
    const listed = name ? ((api.getCommands?.() || []) as Json[]).find((entry) => entry.name === name) : undefined;
    const isExtensionCommand = listed?.source === 'extension';
    const content = contentForPi(message, images);

    if (!ctx.isIdle() && !isExtensionCommand) {
      const deliverAs = msg.streamingBehavior === 'steer' ? 'steer' : msg.streamingBehavior === 'followUp' ? 'followUp' : null;
      if (!deliverAs) throw new Error('The Pi CLI session is busy. Wait for the reply to finish, or stop it first.');
      api.sendUserMessage(content, { deliverAs, expandPromptTemplates: true });
      respond(socket, msg.id, command, true, { disposition: 'queued' });
      return;
    }

    api.sendUserMessage(content, { expandPromptTemplates: true });
    respond(socket, msg.id, command, true, { disposition: isExtensionCommand ? 'handled' : 'started' });
  }

  function sessionStats(ctx: ExtensionContext): Json {
    let userMessages = 0;
    let assistantMessages = 0;
    let toolResults = 0;
    let totalMessages = 0;
    let toolCalls = 0;
    const tokens = { input: 0, output: 0, cacheRead: 0, cacheWrite: 0 };
    let cost = 0;
    const addUsage = (usage: Json | undefined) => {
      if (!usage || typeof usage !== 'object') return;
      tokens.input += Number(usage.input) || 0;
      tokens.output += Number(usage.output) || 0;
      tokens.cacheRead += Number(usage.cacheRead) || 0;
      tokens.cacheWrite += Number(usage.cacheWrite) || 0;
      const usageCost = usage.cost;
      cost += typeof usageCost === 'number' ? usageCost : (Number(usageCost?.total) || 0);
    };
    const entries = ctx.sessionManager.getEntries() as Json[];
    for (const entry of entries) {
      if (entry.type === 'usage') addUsage(entry.usage);
      else if ((entry.type === 'branch_summary' || entry.type === 'compaction') && entry.usage) addUsage(entry.usage);
      if (entry.type !== 'message') continue;
      totalMessages++;
      const message = entry.message as Json | undefined;
      if (!message) continue;
      if (message.role === 'user') {
        userMessages++;
      } else if (message.role === 'toolResult') {
        toolResults++;
        if (message.usage) addUsage(message.usage);
      } else if (message.role === 'assistant') {
        assistantMessages++;
        if (Array.isArray(message.content)) {
          toolCalls += message.content.filter((block: Json) => block?.type === 'toolCall').length;
        }
        addUsage(message.usage);
      }
    }
    return {
      sessionFile: ctx.sessionManager.getSessionFile(),
      sessionId: ctx.sessionManager.getSessionId(),
      userMessages,
      assistantMessages,
      toolCalls,
      toolResults,
      totalMessages,
      tokens: { ...tokens, total: tokens.input + tokens.output + tokens.cacheRead + tokens.cacheWrite },
      cost,
      contextUsage: ctx.getContextUsage(),
    };
  }

  function on(name: string, fn: (event: Json, ctx: ExtensionContext) => void) {
    api.on(name, (event: Json, ctx: ExtensionContext) => {
      ctxRef = ctx;
      fn(event || {}, ctx);
    });
  }

  on('session_start', (event, ctx) => {
    ctxRef = ctx;
    if (ctx.mode !== 'tui') return;
    compactionActive = false;
    pendingCompact = null;
    if (!starting) {
      starting = true;
      desired = true;
      connect();
    } else if (bridgeReady) {
      sendBridgeState();
    } else if (!ws) {
      scheduleReconnect();
    }
  });
  on('session_shutdown', () => {
    stopped = true;
    desired = false;
    closeSocket();
  });
  on('session_info_changed', (event) => {
    if (typeof event.name === 'string' && event.name.trim()) sendEvent({ type: 'session_name', name: event.name });
  });
  on('session_before_compact', (event) => {
    compactionActive = true;
    sendEvent({ type: 'compaction_start', reason: event.reason || 'manual' });
  });
  on('session_compact', (event) => {
    compactionActive = false;
    const entry = (event.compactionEntry || {}) as Json;
    sendEvent({
      type: 'compaction_end',
      reason: event.reason || 'manual',
      result: {
        summary: entry.summary,
        firstKeptEntryId: entry.firstKeptEntryId,
        tokensBefore: entry.tokensBefore,
        ...(entry.usage ? { usage: entry.usage } : {}),
      },
      aborted: false,
      willRetry: !!event.willRetry,
    });
    finishCompactSuccess({
      summary: entry.summary,
      firstKeptEntryId: entry.firstKeptEntryId,
      tokensBefore: entry.tokensBefore,
      ...(entry.usage ? { usage: entry.usage } : {}),
    });
  });
  on('session_compact_failed', (event) => {
    compactionActive = false;
    sendEvent({
      type: 'compaction_end',
      reason: event.reason || 'manual',
      aborted: !!event.aborted,
      ...(event.errorMessage ? { errorMessage: event.errorMessage } : {}),
      willRetry: !!event.willRetry,
    });
    finishCompactError(event.errorMessage || (event.aborted ? 'Compaction was aborted' : 'Compaction failed'));
  });
  on('session_tree', () => {
    if (navInFlight) return;
    sendBridgeState();
  });
  on('agent_start', () => sendEvent({ type: 'agent_start' }));
  on('turn_start', (event) => sendEvent({ type: 'turn_start', turnIndex: event.turnIndex, timestamp: event.timestamp }));
  on('agent_end', (event) => sendEvent({ type: 'agent_end', willRetry: !!event.willRetry }));
  on('agent_settled', (event) => sendEvent({ type: 'agent_settled', aborted: !!event.aborted }));
  on('message_start', (event) => sendEvent({ type: 'message_start', message: event.message }));
  on('message_update', (event) => {
    const assistantMessageEvent = toWireAssistantEvent(event.assistantMessageEvent);
    sendEvent({
      type: 'message_update',
      ...(event.message?.usage ? { usage: event.message.usage } : {}),
      ...(assistantMessageEvent ? { assistantMessageEvent } : {}),
    });
  });
  on('message_end', (event) => sendEvent({ type: 'message_end', message: event.message }));
  on('tool_execution_start', (event) => sendEvent({
    type: 'tool_execution_start',
    toolCallId: event.toolCallId,
    toolName: event.toolName,
    args: event.args,
    ...(event.parentToolCallId ? { parentToolCallId: event.parentToolCallId } : {}),
  }));
  on('tool_execution_update', (event) => sendEvent({
    type: 'tool_execution_update',
    toolCallId: event.toolCallId,
    toolName: event.toolName,
    args: event.args,
    partialResult: event.partialResult,
    ...(event.parentToolCallId ? { parentToolCallId: event.parentToolCallId } : {}),
  }));
  on('tool_execution_end', (event) => sendEvent({
    type: 'tool_execution_end',
    toolCallId: event.toolCallId,
    toolName: event.toolName,
    result: event.result,
    isError: event.isError,
    ...(event.durationMs !== undefined ? { durationMs: event.durationMs } : {}),
    ...(event.parentToolCallId ? { parentToolCallId: event.parentToolCallId } : {}),
  }));
  on('model_select', (event) => sendEvent({ type: 'model_select', model: event.model, previousModel: event.previousModel, source: event.source }));
  on('thinking_level_select', (event) => sendEvent({ type: 'thinking_level_changed', level: event.level, previousLevel: event.previousLevel }));

  api.registerCommand(NAVIGATE_COMMAND, {
    description: 'Move the session leaf to an entry (used by the Tau web UI tree view)',
    handler: async (args: string, ctx: ExtensionContext & Json) => {
      ctxRef = ctx;
      const entryId = args.trim();
      try {
        if (!entryId) throw new Error(`/${NAVIGATE_COMMAND}: missing target entry id`);
        if (!ctx.isIdle()) throw new Error('Cannot navigate the session tree while the agent is streaming; abort or wait for the turn to finish');
        if (!ctx.sessionManager.getEntry(entryId)) throw new Error(`Entry ${entryId} not found in the session tree`);
        const previousLeafId = ctx.sessionManager.getLeafId();
        const result = await ctx.navigateTree(entryId, { summarize: false });
        if (result?.cancelled) throw new Error('A pi extension cancelled the tree navigation');
        if (ctx.sessionManager.getLeafId() !== previousLeafId) {
          api.appendEntry(NAVIGATION_MARKER_TYPE, { navigatedTo: entryId });
        }
      } catch (e) {
        const message = e instanceof Error ? e.message : String(e);
        sendEvent({ type: 'extension_error', extensionPath: `command:${NAVIGATE_COMMAND}`, event: 'command', error: message });
        throw e;
      } finally {
        finishNav();
      }
    },
  });

  api.registerCommand(BRIDGE_COMMAND, {
    description: 'Show or change the connection that mirrors this Pi CLI session in Tau',
    handler: (args: string, ctx: ExtensionContext) => {
      ctxRef = ctx;
      const action = String(args || '').trim().toLowerCase();
      if (ctx.mode !== 'tui') {
        ctx.ui.notify('Tau mirror only works in Pi\'s terminal UI.', 'info');
        return;
      }
      if (action === 'connect') {
        stopped = false;
        desired = true;
        if (!starting) starting = true;
        connect();
        ctx.ui.notify('Tau mirror: connecting.', 'info');
        return;
      }
      if (action === 'disconnect') {
        desired = false;
        closeSocket();
        ctx.ui.notify('Tau mirror: disconnected.', 'info');
        return;
      }
      if (action && action !== 'status') {
        ctx.ui.notify('Usage: /tau-mirror [status|connect|disconnect]', 'info');
        return;
      }
      const state = ws && ws.readyState === WebSocket.OPEN && bridgeReady
        ? `connected${assignedSessionId ? ` (${assignedSessionId})` : ''}`
        : ws && ws.readyState === WebSocket.CONNECTING
          ? 'connecting'
          : desired ? 'waiting for Tau' : 'disconnected';
      ctx.ui.notify(`Tau mirror: ${state}`, 'info');
    },
  });
}
