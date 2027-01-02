/** The color theme and the light, dark or system mode, persisted to localStorage. */

import * as React from "react";

export type Theme = "light" | "dark" | "system";

/** The color themes. Their colors are in index.css and themes.css. */
export const PALETTES = [
  { value: "arctic", label: "Arctic" },
  { value: "lagoon", label: "Lagoon" },
  { value: "aurora", label: "Aurora" },
  { value: "dune", label: "Dune" },
  { value: "graphite", label: "Graphite" },
] as const;

export type Palette = (typeof PALETTES)[number]["value"];

const STORAGE_KEY = "beacon-web.theme";
const PALETTE_KEY = "beacon-web.palette";
const DARK_QUERY = "(prefers-color-scheme: dark)";

interface ThemeContextValue {
  /** The user's selection (may be "system"). */
  theme: Theme;
  /** The currently applied appearance ("light" | "dark"). */
  resolved: "light" | "dark";
  setTheme: (theme: Theme) => void;
  palette: Palette;
  setPalette: (palette: Palette) => void;
}

const ThemeContext = React.createContext<ThemeContextValue | null>(null);

function loadTheme(): Theme {
  const stored = localStorage.getItem(STORAGE_KEY);
  return stored === "light" || stored === "dark" ? stored : "system";
}

function loadPalette(): Palette {
  const stored = localStorage.getItem(PALETTE_KEY);
  return PALETTES.find(({ value }) => value === stored)?.value ?? "arctic";
}

function watchDark(onChange: () => void): () => void {
  const query = window.matchMedia(DARK_QUERY);
  query.addEventListener("change", onChange);
  return () => query.removeEventListener("change", onChange);
}

export function ThemeProvider({ children }: { children: React.ReactNode }) {
  const [theme, setTheme] = React.useState(loadTheme);
  const [palette, setPalette] = React.useState(loadPalette);
  const prefersDark = React.useSyncExternalStore(
    watchDark,
    () => window.matchMedia(DARK_QUERY).matches,
  );
  const resolved = theme === "system" ? (prefersDark ? "dark" : "light") : theme;

  // A layout effect, so the editor reads the new colors in its own effects.
  React.useLayoutEffect(() => {
    const root = document.documentElement;
    root.classList.toggle("dark", resolved === "dark");
    root.style.colorScheme = resolved;
    root.dataset.palette = palette;
  }, [resolved, palette]);

  React.useEffect(() => {
    localStorage.setItem(STORAGE_KEY, theme);
    localStorage.setItem(PALETTE_KEY, palette);
  }, [theme, palette]);

  const value = React.useMemo(
    () => ({ theme, resolved, setTheme, palette, setPalette }),
    [theme, resolved, palette],
  );

  return <ThemeContext.Provider value={value}>{children}</ThemeContext.Provider>;
}

export function useTheme(): ThemeContextValue {
  const ctx = React.useContext(ThemeContext);
  if (!ctx) throw new Error("useTheme must be used within <ThemeProvider>");
  return ctx;
}
