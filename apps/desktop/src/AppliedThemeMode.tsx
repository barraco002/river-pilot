import { useEffect, useLayoutEffect, useState } from 'react';
import { getCurrentWindow } from '@tauri-apps/api/window';
import {
  appliedPalette,
  currentPalette,
  PALETTE_APPLIED_EVENT,
  PALETTE_CHOSEN_EVENT,
  paletteForcedMode,
  type ThemeChoice,
} from './colorTheme';
import { useThemeMode } from './themeMode';

/**
 * Keeps the window in the saved mode, light or dark, following the system while none is
 * saved. A single-mode theme (`ThemePalette.forcedMode`) overrides `<html data-theme>`
 * whenever applied (including hover previews) and overrides the native window theme while
 * chosen, restoring the saved or system mode when switching away.
 */
export function AppliedThemeMode({ fail }: { fail(error: unknown): void }) {
  const preference = useThemeMode();
  const [shown, setShown] = useState<ThemeChoice>(() => appliedPalette());
  const [chosen, setChosen] = useState<ThemeChoice>(() => currentPalette());
  const [system] = useState(() => window.matchMedia('(prefers-color-scheme: dark)'));
  const [systemDark, setSystemDark] = useState(system.matches);

  const shownForced = paletteForcedMode(shown);
  const chosenForced = paletteForcedMode(chosen);
  const theme = shownForced ?? preference ?? (systemDark ? 'dark' : 'light');
  const windowPreference = chosenForced ?? preference;

  useLayoutEffect(() => {
    document.documentElement.dataset.theme = theme;
  }, [theme]);
  useEffect(() => {
    void getCurrentWindow().setTheme(windowPreference).catch(fail);
  }, [windowPreference, fail]);
  useEffect(() => {
    const syncApplied = () => setShown(appliedPalette());
    const syncChosen = () => setChosen(currentPalette());
    window.addEventListener(PALETTE_APPLIED_EVENT, syncApplied);
    window.addEventListener(PALETTE_CHOSEN_EVENT, syncChosen);
    return () => {
      window.removeEventListener(PALETTE_APPLIED_EVENT, syncApplied);
      window.removeEventListener(PALETTE_CHOSEN_EVENT, syncChosen);
    };
  }, []);
  useEffect(() => {
    const syncSystem = () => setSystemDark(system.matches);
    system.addEventListener('change', syncSystem);
    return () => system.removeEventListener('change', syncSystem);
  }, [system]);
  return null;
}
