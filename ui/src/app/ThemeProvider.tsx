import { createContext, type ReactNode, use, useCallback, useMemo, useState } from "react";
import { applyTheme, readTheme, storeTheme, type Theme } from "./theme";

interface ThemeContextValue {
  theme: Theme;
  setTheme: (theme: Theme) => void;
}

const ThemeContext = createContext<ThemeContextValue | null>(null);

/** ThemeProvider holds the theme, starting from the stored one; setTheme applies and stores it. */
export function ThemeProvider({ children }: { children: ReactNode }) {
  const [theme, setThemeState] = useState<Theme>(() => readTheme(localStorage));

  const setTheme = useCallback((next: Theme) => {
    applyTheme(document.documentElement, next);
    storeTheme(localStorage, next);
    setThemeState(next);
  }, []);

  const value = useMemo(() => ({ theme, setTheme }), [theme, setTheme]);
  return <ThemeContext value={value}>{children}</ThemeContext>;
}

export function useTheme(): ThemeContextValue {
  const value = use(ThemeContext);
  if (!value) throw new Error("useTheme outside ThemeProvider");
  return value;
}
