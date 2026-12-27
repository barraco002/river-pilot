// @vitest-environment jsdom
import { act } from 'react';
import { createRoot } from 'react-dom/client';
import { expect, it, vi } from 'vitest';
import { DocumentReader } from '../src/DocumentReader';
import { knownPrs, ThreadRepositories } from '../src/githubRepositories';
import { Actions, Files, FileThread, ThreadTitles } from '../src/hooks';
import { setReaderDocument } from '../src/readerStore';
import { Transcript } from '../src/ThreadChat';
import { applyTranscriptEvent } from '../src/transcripts';
import type { Item } from '../src/types';

vi.mock('@tauri-apps/api/core', () => ({
  invoke: vi.fn(() => Promise.reject(new Error('unexpected tauri invoke'))),
}));
vi.mock('@tauri-apps/api/event', () => ({
  listen: vi.fn(() => Promise.resolve(() => {})),
}));

const item = (id: string, extra: Partial<Item>): Item => ({
  id,
  threadId: 'worker',
  kind: 'assistant',
  state: 'complete',
  text: '',
  ...extra,
});

const humanRequest = item('human-request', { kind: 'user', text: 'Summarize the plan' });
const humanReply = item('human-reply', { text: 'Here is the plan for you.', reply: true });
const peerRequest = item('peer-request', {
  kind: 'user',
  from: 'caller',
  text: 'Review the branch and report back.\n\nMore detail follows.',
});
const peerReply = item('peer-reply', { text: 'Branch reviewed; two findings.', to: 'caller' });

function stubEnvironment() {
  vi.stubGlobal('IS_REACT_ACT_ENVIRONMENT', true);
  vi.stubGlobal('matchMedia', () => ({ matches: true }));
  vi.stubGlobal(
    'ResizeObserver',
    class {
      observe() {}
      disconnect() {}
    },
  );
}

it('keeps peer requests folded and unfolds the latest peer reply directly on the canvas', () => {
  stubEnvironment();
  const container = document.createElement('div');
  const root = createRoot(container);
  act(() =>
    root.render(
      <ThreadTitles.Provider value={{ caller: 'Infra review' }}>
        <Transcript
          items={[humanRequest, humanReply, peerRequest, peerReply]}
          cwd="/repo"
          threadId="worker"
          status="idle"
          openDocument={vi.fn()}
          fail={vi.fn()}
          fork={undefined}
        />
      </ThreadTitles.Provider>,
    ),
  );
  const row = (id: string) =>
    container.querySelector(`.message:not(.collapsed-updates)[data-item-id="${id}"]`)!;

  expect(row('human-request').className).toBe('message user');
  expect(row('human-reply').className).toBe('message assistant');
  expect(row('human-reply').textContent).toContain('Here is the plan for you.');

  // The caller's request folds with the turn's work; the reply to the caller renders open on canvas.
  const span = container.querySelector<HTMLDetailsElement>('.collapsed-updates')!;
  expect(span.dataset.scrollItems).toBe('peer-request');
  expect(span.nextElementSibling).toBe(row('peer-reply'));
  act(() => {
    span.open = true;
    span.dispatchEvent(new Event('toggle'));
  });

  const request = row('peer-request');
  expect(request.classList.contains('peer')).toBe(true);
  expect(request.classList.contains('assistant')).toBe(false);
  expect(request.querySelector('details')?.hasAttribute('open')).toBe(false);
  expect(request.querySelector('.user-text')).toBeNull();
  expect(request.querySelector('.message-from')?.textContent).toBe('← Infra review');
  expect(request.querySelector('[data-link-kind="thread"]')?.getAttribute('data-link-id')).toBe(
    'caller',
  );
  expect(request.querySelector('.tool-subject')?.textContent).toBe(
    'Review the branch and report back. More detail follows.',
  );

  // The latest peer reply renders unfolded directly on the canvas (no speech bubble, no duplicate excerpt).
  const reply = row('peer-reply');
  expect(reply.classList.contains('peer')).toBe(true);
  expect(reply.classList.contains('peer-reply')).toBe(true);
  expect(reply.classList.contains('expanded')).toBe(true);
  expect(reply.querySelector('.bubble')).toBeNull();
  expect(reply.querySelector('.tool-subject')).toBeNull();
  expect(reply.querySelector(':scope > .markdown')?.textContent).toContain(
    'Branch reviewed; two findings.',
  );
  expect(reply.querySelector('.message-from')?.textContent).toBe('→ Infra review');
  expect(reply.querySelector('[data-link-kind="thread"]')?.getAttribute('data-link-id')).toBe(
    'caller',
  );

  // Users can still collapse an open peer reply via its toggle button.
  const toggle = reply.querySelector<HTMLButtonElement>('.peer-reply-toggle')!;
  expect(toggle.getAttribute('aria-expanded')).toBe('true');
  act(() => toggle.click());
  expect(reply.classList.contains('folded')).toBe(true);
  expect(reply.querySelector(':scope > .markdown')).toBeNull();
  expect(reply.querySelector('.tool-subject')?.textContent).toBe('Branch reviewed; two findings.');

  act(() => root.unmount());
  vi.unstubAllGlobals();
});

it('keeps only the latest peer reply unfolded in a multi-turn peer thread and folds earlier ones', () => {
  stubEnvironment();
  const openInReader = vi.fn();
  const firstReply = item('peer-reply-1', {
    text: 'Initial pass complete; waiting on follow-up.',
    to: 'caller',
  });
  const secondRequest = item('peer-request-2', {
    kind: 'user',
    from: 'caller',
    text: 'Now draft the full design comparison.',
  });
  const secondReply = item('peer-reply-2', {
    text: '## 1. Architecture\n\n| Layer | Local | Remote |\n| --- | --- | --- |\n| Cache | SQLite | Postgres |',
    to: 'caller',
  });
  const container = document.createElement('div');
  const root = createRoot(container);
  act(() =>
    root.render(
      <ThreadTitles.Provider value={{ caller: 'Coordinator' }}>
        <Transcript
          items={[peerRequest, firstReply, secondRequest, secondReply]}
          cwd="/repo"
          threadId="worker"
          status="idle"
          openDocument={vi.fn()}
          openInReader={openInReader}
          fail={vi.fn()}
          fork={undefined}
        />
      </ThreadTitles.Provider>,
    ),
  );
  const row = (id: string) =>
    container.querySelector(`.message:not(.collapsed-updates)[data-item-id="${id}"]`)!;

  const earlier = row('peer-reply-1');
  expect(earlier.classList.contains('folded')).toBe(true);
  expect(earlier.querySelector(':scope > .markdown')).toBeNull();
  expect(earlier.querySelector('.tool-subject')?.textContent).toBe(
    'Initial pass complete; waiting on follow-up.',
  );

  const latest = row('peer-reply-2');
  expect(latest.classList.contains('expanded')).toBe(true);
  expect(latest.querySelector('.bubble')).toBeNull();
  expect(latest.querySelector(':scope > .markdown h2')?.textContent).toBe('1. Architecture');
  expect(latest.querySelector(':scope > .markdown table')).not.toBeNull();

  // Structured reply offers "Open in Reader" and passes the item through on click.
  const readerButton = latest.querySelector<HTMLButtonElement>('.open-reader-button');
  expect(readerButton).not.toBeNull();
  act(() => readerButton!.click());
  expect(openInReader).toHaveBeenCalledExactlyOnceWith(secondReply);

  // Expanding the earlier folded reply unfolds it directly on the canvas too (no bubble).
  act(() => earlier.querySelector<HTMLButtonElement>('.peer-reply-excerpt')!.click());
  expect(earlier.classList.contains('expanded')).toBe(true);
  expect(earlier.querySelector('.bubble')).toBeNull();
  expect(earlier.querySelector(':scope > .markdown')?.textContent).toContain(
    'Initial pass complete; waiting on follow-up.',
  );

  act(() => root.unmount());
  vi.unstubAllGlobals();
});

it('marks a streamed reply with its calling thread and leaves human replies unmarked', () => {
  const streamed = [item('peer-reply', { text: 'Done' }), item('human-reply', { text: 'Done' })];
  const marked = applyTranscriptEvent(streamed, {
    kind: 'reply',
    threadId: 'worker',
    itemId: 'peer-reply',
    human: false,
    to: 'caller',
  });
  expect(marked[0].to).toBe('caller');
  const human = applyTranscriptEvent(marked, {
    kind: 'reply',
    threadId: 'worker',
    itemId: 'human-reply',
    human: true,
  });
  expect(human[1]).toMatchObject({ reply: true, display: 'reply' });
  expect(human[1].to).toBeUndefined();
});

it('renders external teammate senders cleanly without Unavailable thread while preserving Unavailable thread for missing local threads', () => {
  stubEnvironment();
  const longPeerId = 'd3c36204ff9a8b7c6d5e4f3a2b1c0d9e8f7a6b5c4d3e2f1a0b9c8d7e6f5a4b3c';
  const externalPeerReply = item('ext-peer-result', {
    kind: 'peer',
    from: `external:${longPeerId}`,
    text: 'Remote teammate finished checking the logs.',
    peer: { kind: 'result', requestId: 'req-ext-1' },
  });
  const externalUserMsg = item('ext-user-msg', {
    kind: 'user',
    from: 'external:alice_dev@example.com',
    text: 'Can you summarize the failing job?',
    message: { type: 'text', text: 'Can you summarize the failing job?' },
  });
  const externalRequest = item('ext-req', {
    kind: 'user',
    from: 'external:peer-bob',
    text: 'Check status of shard 4.',
  });
  const missingLocalPeer = item('missing-local-peer', {
    kind: 'peer',
    from: 'missing-local-thread-id',
    text: 'Message from a deleted local thread.',
    peer: { kind: 'message' },
  });
  const container = document.createElement('div');
  const root = createRoot(container);
  act(() =>
    root.render(
      <ThreadTitles.Provider value={{ caller: 'Known Local' }}>
        <Transcript
          items={[externalPeerReply, externalUserMsg, externalRequest, missingLocalPeer]}
          cwd="/repo"
          threadId="worker"
          status="idle"
          openDocument={vi.fn()}
          fail={vi.fn()}
          fork={undefined}
        />
      </ThreadTitles.Provider>,
    ),
  );

  // Unfold any collapsed update spans so all peer items are rendered in the DOM.
  for (const span of container.querySelectorAll<HTMLDetailsElement>('.collapsed-updates')) {
    act(() => {
      span.open = true;
      span.dispatchEvent(new Event('toggle'));
    });
  }

  const row = (id: string) =>
    container.querySelector(`.message:not(.collapsed-updates)[data-item-id="${id}"]`)!;

  const extResultRow = row('ext-peer-result');
  expect(extResultRow.querySelector('.message-from')?.textContent).toBe(
    'From Teammate (d3c36204…)',
  );
  expect(extResultRow.textContent).not.toContain('Unavailable thread');
  expect(extResultRow.querySelector('[data-link-kind="thread"]')).toBeNull();
  expect(extResultRow.querySelector('.peer-external-sender')?.getAttribute('title')).toContain(
    longPeerId,
  );

  const extUserRow = row('ext-user-msg');
  expect(extUserRow.querySelector('.message-from')?.textContent).toBe(
    'From Teammate (alice_dev@example.com)',
  );
  expect(extUserRow.textContent).not.toContain('Unavailable thread');
  expect(extUserRow.querySelector('[data-link-kind="thread"]')).toBeNull();

  const extReqRow = row('ext-req');
  expect(extReqRow.querySelector('.message-from')?.textContent).toBe('← Teammate (peer-bob)');
  expect(extReqRow.textContent).not.toContain('Unavailable thread');
  expect(extReqRow.querySelector('[data-link-kind="thread"]')).toBeNull();

  // Genuine missing local thread reference continues rendering Unavailable thread.
  const missingRow = row('missing-local-peer');
  expect(missingRow.querySelector('.message-from')?.textContent).toContain('Unavailable thread');
  expect(missingRow.querySelector('[data-link-kind="thread"]')?.getAttribute('data-link-id')).toBe(
    'missing-local-thread-id',
  );

  act(() => root.unmount());
  vi.unstubAllGlobals();
});

it('sandboxes untrusted external teammate text from local file/media probing, PR auto-linking, and owner error reporting, and renders external recipients in replies and DocumentReader', async () => {
  stubEnvironment();
  const { invoke } = await import('@tauri-apps/api/core');
  vi.mocked(invoke).mockClear();
  const actSpy = vi.fn(() => Promise.resolve({}));
  const readImageSpy = vi.fn(() => Promise.resolve({ url: 'data:image/png;base64,AAAA' }));
  const openDocumentSpy = vi.fn();

  const untrustedMarkdown = [
    'Check [hosts](/etc/hosts), `src/main.rs:10`, and #123.',
    '![secret](~/secret.png)',
    '![clip](/tmp/secret.mp4)',
  ].join('\n\n');

  const extPeer = item('ext-untrusted-peer', {
    kind: 'peer',
    from: 'external:d3c36204ff9a8b7c6d5e4f3a2b1c0d9e8f7a6b5c4d3e2f1a0b9c8d7e6f5a4b3c',
    text: untrustedMarkdown,
    peer: { kind: 'result', requestId: 'req-ext-2' },
  });
  const extUser = item('ext-untrusted-user', {
    kind: 'user',
    from: 'external:alice_dev@example.com',
    text: untrustedMarkdown,
    message: { type: 'text', text: untrustedMarkdown },
  });
  const extAssistantReply = item('ext-reply-out', {
    kind: 'assistant',
    to: 'external:d3c36204ff9a8b7c6d5e4f3a2b1c0d9e8f7a6b5c4d3e2f1a0b9c8d7e6f5a4b3c',
    text: 'Replied to external teammate.',
  });

  const container = document.createElement('div');
  const root = createRoot(container);
  await act(async () =>
    root.render(
      <Actions.Provider value={{ act: actSpy, answer: vi.fn(), explain: vi.fn() }}>
        <Files.Provider value={{ local: true, readImage: readImageSpy }}>
          <FileThread.Provider value="owner-thread-1">
            <ThreadRepositories.Provider
              value={{
                repoUrl: 'https://github.com/org/private-repo',
                repositories: ['https://github.com/org/private-repo'],
                prs: knownPrs(['https://github.com/org/private-repo/pull/123']),
              }}
            >
              <ThreadTitles.Provider value={{}}>
                <Transcript
                  items={[extPeer, extUser, extAssistantReply]}
                  cwd="/repo"
                  threadId="owner-thread-1"
                  status="idle"
                  openDocument={openDocumentSpy}
                  fail={vi.fn()}
                  fork={undefined}
                />
              </ThreadTitles.Provider>
            </ThreadRepositories.Provider>
          </FileThread.Provider>
        </Files.Provider>
      </Actions.Provider>,
    ),
  );

  // Unfold collapsed update spans and open the peer <details> row so Markdown mounts.
  for (const span of container.querySelectorAll<HTMLDetailsElement>('.collapsed-updates')) {
    await act(async () => {
      span.open = true;
      span.dispatchEvent(new Event('toggle'));
    });
  }
  const peerDetails = container.querySelector<HTMLDetailsElement>(
    '[data-item-id="ext-untrusted-peer"] details.peer-row',
  )!;
  await act(async () => {
    peerDetails.open = true;
    peerDetails.dispatchEvent(new Event('toggle'));
  });

  // Neither external peer row nor external user row renders clickable LocalPathChip anchors/buttons,
  // offers VideoPreview "Save as…" context-menu actions, or links bare #123 to the owner's private repo.
  for (const id of ['ext-untrusted-peer', 'ext-untrusted-user']) {
    const el = container.querySelector(`[data-item-id="${id}"]`)!;
    expect(el.querySelector('a.file-reference')).toBeNull();
    expect(el.querySelector('button.file-reference')).toBeNull();
    expect(el.querySelector('span.file-reference')).not.toBeNull();
    expect(el.querySelector('a[href*="private-repo/pull/123"]')).toBeNull();
    expect(el.textContent).not.toContain('Unavailable thread');

    const videoThumb = el.querySelector<HTMLButtonElement>('.video-thumbnail')!;
    expect(videoThumb).not.toBeNull();
    await act(async () => {
      videoThumb.dispatchEvent(
        new MouseEvent('contextmenu', {
          bubbles: true,
          cancelable: true,
          clientX: 20,
          clientY: 20,
        }),
      );
    });
    expect(document.body.textContent).not.toContain('Save as…');
    expect(document.body.textContent).not.toContain('Open externally');
  }
  expect(readImageSpy).not.toHaveBeenCalled();
  expect(openDocumentSpy).not.toHaveBeenCalled();
  expect(actSpy).not.toHaveBeenCalled();
  expect(vi.mocked(invoke)).not.toHaveBeenCalledWith('classify_path', expect.anything());
  expect(vi.mocked(invoke)).not.toHaveBeenCalledWith('open_media_stream', expect.anything());
  expect(vi.mocked(invoke)).not.toHaveBeenCalledWith('save_media_as', expect.anything());
  expect(vi.mocked(invoke)).not.toHaveBeenCalledWith('open_media_file', expect.anything());

  // Outgoing assistant reply addressed to an external teammate renders teammate label cleanly.
  const replyRow = container.querySelector('[data-item-id="ext-reply-out"]')!;
  expect(replyRow.querySelector('.message-from')?.textContent).toBe('→ Teammate (d3c36204…)');
  expect(replyRow.textContent).not.toContain('Unavailable thread');

  // DocumentReader also renders external teammate recipientId cleanly without Unavailable thread.
  setReaderDocument({
    threadId: 'owner-thread-1',
    itemId: 'ext-reply-out',
    title: 'External Reply',
    recipientId: 'external:d3c36204ff9a8b7c6d5e4f3a2b1c0d9e8f7a6b5c4d3e2f1a0b9c8d7e6f5a4b3c',
    at: '2026-12-26T03:00:00Z',
    host: null,
    cwd: '/repo',
    text: '## Reply\n\nAll checks green.',
  });
  await act(async () =>
    root.render(
      <ThreadTitles.Provider value={{}}>
        <DocumentReader
          threadId="owner-thread-1"
          itemId="ext-reply-out"
          fallbackTitle="Reply"
          openDocument={vi.fn()}
        />
      </ThreadTitles.Provider>,
    ),
  );
  const readerRecipient = container.querySelector('.reader-header-recipient')?.textContent ?? '';
  expect(readerRecipient).toContain('Teammate (d3c36204…)');
  expect(readerRecipient).not.toContain('Unavailable thread');

  await act(async () => root.unmount());
  vi.unstubAllGlobals();
});
