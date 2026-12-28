// @vitest-environment jsdom
import { act } from 'react';
import { createRoot, type Root } from 'react-dom/client';
import { afterEach, beforeEach, expect, it, vi } from 'vitest';
import { App } from '../src/App';
import { act as appAction, backend, workflow } from '../src/api';
import { followOutbox } from '../src/outbox';
import { localTimestamp } from '../src/Timestamp';
import { defaultConfig, type Thread } from '../src/types';

const native = vi.hoisted(() => ({
  invoke: vi.fn<(command: string, args?: Record<string, unknown>) => Promise<unknown>>(),
  listeners: new Map<string, Set<(event: { payload: unknown }) => void>>(),
  delayListen: new Map<string, Promise<void>>(),
}));
vi.mock('@tauri-apps/api/core', () => ({ invoke: native.invoke }));
vi.mock('@tauri-apps/api/event', () => ({
  listen: vi.fn(async (name: string, callback: (event: { payload: unknown }) => void) => {
    const gate = native.delayListen.get(name);
    if (gate) await gate;
    const callbacks = native.listeners.get(name) ?? new Set();
    native.listeners.set(name, callbacks.add(callback));
    return () => callbacks.delete(callback);
  }),
  emit: vi.fn(async () => {}),
}));
vi.mock('@tauri-apps/api/window', () => ({ getCurrentWindow: () => ({}) }));
vi.mock('@tauri-apps/api/webview', () => ({
  getCurrentWebview: () => ({ setZoom: vi.fn(async () => {}) }),
}));
vi.mock('../src/windowWatch', () => ({ watchWindowFit: () => () => {} }));
vi.mock('../src/fullScreenPreference', () => ({ applyFullScreenPreference: async () => {} }));
vi.mock('../src/api', () => ({
  act: vi.fn(),
  backend: vi.fn(),
  saveThread: vi.fn(async () => ({})),
  workflow: vi.fn(),
}));
vi.mock('../src/ThreadHeader', () => ({
  ThreadHeader: () => null,
  useDetails: () => ({ details: undefined, error: '' }),
  prefetchDetails: async () => {},
}));
vi.mock('../src/RecordPane', () => ({ RecordPane: () => null }));
vi.mock('../src/Activity', () => ({ Activity: () => null }));
vi.mock('../src/StatusBar', () => ({ StatusBar: () => null }));
vi.mock('../src/Toast', () => ({ Toast: () => null }));
vi.mock('../src/AppliedThemeMode', () => ({ AppliedThemeMode: () => null }));
vi.mock('../src/ChatgptControls', () => ({
  useChatgptOffered: () => false,
  useChatgpt: () => ({
    status: { signedIn: false, ready: false },
    phase: null,
    error: '',
    act: vi.fn(),
  }),
}));
vi.mock('../src/UpdateControls', () => ({
  useUpdates: () => ({ status: null, open: false }),
  UpdateDialog: () => null,
}));

const emitNative = (name: string, payload: unknown) => {
  for (const callback of native.listeners.get(name) ?? []) callback({ payload });
};

let container: HTMLDivElement;
let root: Root;

const callerThread: Thread = {
  id: 'caller-thread',
  title: 'Ask teammate for review',
  cwd: '/tmp/project',
  model: '',
  effort: '',
  window: 0,
  contextWindow: null,
  instructions: '',
  placement: 'active',
  hold: '',
  position: 1,
  draft: '',
  document: '',
  scroll: 0,
  status: 'idle',
  unread: false,
  untitled: false,
  queuePaused: false,
  warp: null,
};

let hostedRequests: { id: string; callerId: string; unreachableSince?: string }[];

beforeEach(async () => {
  vi.stubGlobal('IS_REACT_ACT_ENVIRONMENT', true);
  vi.stubGlobal(
    'ResizeObserver',
    class {
      observe() {}
      disconnect() {}
    },
  );
  vi.stubGlobal('matchMedia', () => ({
    matches: true,
    addEventListener() {},
    removeEventListener() {},
  }));
  await followOutbox();
  container = document.createElement('div');
  document.body.append(container);
  root = createRoot(container);
  hostedRequests = [];
  vi.mocked(workflow).mockImplementation(async () => ({ prs: [] }));
  vi.mocked(appAction).mockImplementation(() => new Promise(() => {}));
  vi.mocked(backend).mockImplementation(async () => ({ docs: [], skills: [], invalidSkills: [] }));
  native.invoke.mockImplementation(async (command, args) => {
    if (command === 'rows') {
      return {
        entries: [{ seq: 1, tbl: 'threads', key: callerThread.id, row: { body: callerThread } }],
        through: 1,
      };
    }
    if (command === 'views') {
      return { outstandingRequests: [], hostedRequests, closable: [] };
    }
    if (command === 'snapshot') {
      return {
        threads: [callerThread],
        queued: [],
        warps: [],
        welcome: { threadId: null, dismissed: true },
        config: { ...defaultConfig, defaultWorkspace: '/tmp/project' },
        configPath: '/tmp/config.toml',
        home: '/tmp',
        project: null,
        launchThreads: null,
        error: null,
      };
    }
    if (command === 'transcript_page') return { threadId: args?.threadId, items: [], before: null };
    if (
      [
        'frontend_loaded',
        'attach_sync_progress',
        'attach_resumed',
        'attach_badge',
        'set_tray_state',
        'set_thread_menu',
        'set_menu_keys',
        'tail_from',
        'attach_host',
        'compose_save_draft',
        'take_notification_target',
        'take_link',
      ].includes(command)
    )
      return null;
    if (command === 'usage_state') return { offered: false, enabled: false };
    if (command === 'swipe_between_pages') return false;
    if (command === 'app_notices') return [];
    throw new Error(`Unexpected IPC command: ${command}`);
  });
});

afterEach(async () => {
  await act(async () => root.unmount());
  container.remove();
  native.listeners.clear();
  native.delayListen.clear();
  localStorage.clear();
  vi.clearAllMocks();
  vi.unstubAllGlobals();
});

const flush = async () => {
  for (let i = 0; i < 6; i++) {
    await act(async () => {
      await Promise.resolve();
    });
  }
};

it('shows plain local-time unreachable note for waiting hosted requests and clears it when the host answers', async () => {
  const sinceIso = '2026-12-27T19:10:00Z';
  const expectedLocal = localTimestamp(sinceIso, 'time')!;
  hostedRequests = [{ id: 'req-hosted-1', callerId: callerThread.id, unreachableSince: sinceIso }];
  localStorage.setItem('river-pilot-selected', callerThread.id);

  await act(async () => {
    root.render(<App />);
  });
  await flush();

  const note = container.querySelector('.hosted-wait-note');
  expect(note).not.toBeNull();
  const text = note?.textContent ?? '';
  expect(text).toBe(`Can't reach the other computer since ${expectedLocal}. Still trying.`);
  expect(text).not.toContain('2026-12-27T19:10:00Z');
  for (const forbidden of ['Iroh', 'QUIC', 'endpoint', 'host_id', 'route', 'RPC', 'probe']) {
    expect(text.toLowerCase()).not.toContain(forbidden.toLowerCase());
  }

  // Host answers again -> note disappears while the waiting request stays visible.
  hostedRequests = [{ id: 'req-hosted-1', callerId: callerThread.id }];
  await act(async () =>
    emitNative('river-pilot-team-shares-changed', { hostedWaitsChanged: true }),
  );
  await flush();

  expect(container.querySelector('.hosted-wait-note')).toBeNull();
  expect(container.querySelector('.hosted-waits')).not.toBeNull();

  // Reply arrives / request completes -> waiting strip disappears completely.
  hostedRequests = [];
  await act(async () =>
    emitNative('river-pilot-team-shares-changed', { hostedWaitsChanged: true }),
  );
  await flush();

  expect(container.querySelector('.hosted-waits')).toBeNull();
});

it('refreshes views once hosted-wait listener registers so startup reachability changes are never lost', async () => {
  const sinceIso = '2026-12-27T19:10:00Z';
  const expectedLocal = localTimestamp(sinceIso, 'time')!;
  let releaseListen!: () => void;
  native.delayListen.set(
    'river-pilot-team-shares-changed',
    new Promise<void>((resolve) => {
      releaseListen = resolve;
    }),
  );
  hostedRequests = [{ id: 'req-hosted-2', callerId: callerThread.id }];
  localStorage.setItem('river-pilot-selected', callerThread.id);

  await act(async () => {
    root.render(<App />);
  });
  await flush();

  // Initial read completed before listener finished registering: waiting strip visible, no note yet.
  expect(container.querySelector('.hosted-waits')).not.toBeNull();
  expect(container.querySelector('.hosted-wait-note')).toBeNull();

  // Reachability changes while listener registration is still pending, so the event is missed.
  hostedRequests = [{ id: 'req-hosted-2', callerId: callerThread.id, unreachableSince: sinceIso }];
  await act(async () =>
    emitNative('river-pilot-team-shares-changed', { hostedWaitsChanged: true }),
  );
  await flush();
  expect(container.querySelector('.hosted-wait-note')).toBeNull();

  // Completing listener registration must refresh views and display the missed unreachable note.
  releaseListen();
  await flush();

  const note = container.querySelector('.hosted-wait-note');
  expect(note).not.toBeNull();
  expect(note?.textContent).toBe(
    `Can't reach the other computer since ${expectedLocal}. Still trying.`,
  );
});
