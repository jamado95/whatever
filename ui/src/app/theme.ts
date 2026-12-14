export type Theme = "dark" | "light";

export const DEFAULT_THEME: Theme = "dark";
export const THEME_KEY = "ui.theme";

function isTheme(value: unknown): value is Theme {
  return value === "dark" || value === "light";
}

/**
 * readTheme returns the stored theme, or the default when none is stored, the stored value is
 * invalid, or storage throws.
 */
export function readTheme(storage: Pick<Storage, "getItem">): Theme {
  try {
    const value = storage.getItem(THEME_KEY);
    return isTheme(value) ? value : DEFAULT_THEME;
  } catch {
    return DEFAULT_THEME;
  }
}

/** storeTheme stores theme, ignoring storage errors: the theme then lasts until reload. */
export function storeTheme(storage: Pick<Storage, "setItem">, theme: Theme): void {
  try {
    storage.setItem(THEME_KEY, theme);
  } catch {
    // Storage unavailable or full.
  }
}

/** applyTheme sets the `dark` class on root for the dark theme and removes it for the light one. */
export function applyTheme(root: Pick<HTMLElement, "classList">, theme: Theme): void {
  root.classList.toggle("dark", theme === "dark");
}
