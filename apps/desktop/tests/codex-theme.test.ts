// @vitest-environment jsdom
import { readFileSync } from 'node:fs';
import { afterEach, beforeEach, describe, expect, it } from 'vitest';
import { themeStyles } from './themeStyles';

beforeEach(() => {
  for (const file of themeStyles) {
    const sheet = document.createElement('style');
    sheet.textContent = readFileSync(file, 'utf8');
    document.head.append(sheet);
  }
  document.documentElement.dataset.palette = 'codex';
  document.documentElement.dataset.theme = 'dark';
  document.body.innerHTML = `
    <aside class="sidebar">
      <div class="new-thread-row"><button class="new-thread">New thread</button></div>
      <nav><div class="thread-row selected"><button class="thread-select"><span class="thread-label"><strong>Thread</strong></span></button></div></nav>
    </aside>
    <main class="conversation">
      <div class="messages"><div class="message assistant"></div><div class="message user"><div class="bubble">Request</div></div></div>
      <form class="composer"><textarea></textarea><div class="composer-footer"><button class="attach round">+</button><button class="send round">Send</button></div></form>
    </main>
    <div class="splitter" aria-label="Resize sidebar"></div>
  `;
});

afterEach(() => {
  document.head.replaceChildren();
  document.body.replaceChildren();
  delete document.documentElement.dataset.palette;
  delete document.documentElement.dataset.theme;
});

const style = (selector: string) =>
  getComputedStyle(document.querySelector<HTMLElement>(selector)!);

describe('Codex workspace geometry', () => {
  it('uses Codex grounds, one reading column and the rounded composer', () => {
    expect(style('.composer').getPropertyValue('background')).toBe('var(--surface)');
    expect(style('.composer').borderRadius).toBe('20px');
    expect(style('.composer-footer .send').width).toBe('30px');
    expect(style('.composer-footer .send').height).toBe('30px');
    expect(style('.composer-footer .attach').marginRight).toBe('auto');
    expect(
      getComputedStyle(document.documentElement).getPropertyValue('--column-width').trim(),
    ).toBe('768px');
  });

  it('keeps navigation and replies quiet without hiding states or controls', () => {
    expect(style('.thread-row').borderRadius).toBe('8px');
    expect(style('.thread-select').minHeight).toBe('36px');
    expect(style('.message.assistant').getPropertyValue('--assistant-indent').trim()).toBe('0px');
    expect(style('.message.user .bubble').borderRadius).toBe('18px');
    const splitter = style('.splitter');
    expect(splitter.backgroundColor).toBe('rgba(0, 0, 0, 0)');
    expect(splitter.cursor).toBe('col-resize');
  });

  it('leaves every other theme untouched', () => {
    document.documentElement.dataset.palette = 'mac';
    expect(style('.composer').borderRadius).toBe('12px');
    expect(style('.message.user .bubble').borderRadius).toBe('12px 12px 3px 12px');
    expect(
      getComputedStyle(document.documentElement).getPropertyValue('--column-width').trim(),
    ).toBe('880px');
  });
});
