// @vitest-environment jsdom
import { beforeEach, expect, it, vi } from 'vitest';
import { choosePalette, currentPalette } from '../src/colorTheme';

vi.mock('@tauri-apps/api/window', () => ({
  getCurrentWindow: () => ({
    setEffects: vi.fn(async () => {}),
    clearEffects: vi.fn(async () => {}),
  }),
  Effect: { Sidebar: 'sidebar' },
  EffectState: { FollowsWindowActiveState: 'followsWindowActiveState' },
}));

beforeEach(() => {
  localStorage.clear();
  delete document.documentElement.dataset.palette;
});

it('starts a fresh window in Codex', () => {
  expect(currentPalette()).toBe('codex');
  expect(localStorage.getItem('river-pilot-palette')).toBe('codex');
});

it('moves the previous factory default to Codex, then respects an explicit choice', () => {
  localStorage.setItem('river-pilot-palette', 'mac');
  expect(currentPalette()).toBe('codex');
  choosePalette('mac');
  expect(currentPalette()).toBe('mac');
  expect(localStorage.getItem('river-pilot-codex-default-v1')).toBe('1');
});

it('preserves a custom theme preference until its file can be listed', () => {
  localStorage.setItem('river-pilot-palette', 'user:dusk.json');
  expect(currentPalette()).toBe('codex');
  expect(localStorage.getItem('river-pilot-palette')).toBe('user:dusk.json');
});

it.each(['river-pilot', 'sakura', 'clearwater', 'sortie'] as const)(
  'does not replace an existing %s preference',
  (palette) => {
    localStorage.setItem('river-pilot-palette', palette);
    expect(currentPalette()).toBe(palette);
  },
);
