import { describe, expect, it } from "vitest";
import { applyTheme, readTheme, storeTheme, THEME_KEY, type Theme } from "./theme";

function memoryStorage(initial: Record<string, string> = {}) {
  const items = new Map(Object.entries(initial));
  return {
    getItem: (key: string) => items.get(key) ?? null,
    setItem: (key: string, value: string) => {
      items.set(key, value);
    },
  };
}

const throwing = {
  getItem: (): string | null => {
    throw new Error("denied");
  },
  setItem: (): void => {
    throw new Error("denied");
  },
};

function fakeRoot(classes: string[] = []) {
  const set = new Set(classes);
  const classList = {
    toggle: (name: string, force?: boolean) => {
      const on = force ?? !set.has(name);
      if (on) set.add(name);
      else set.delete(name);
      return on;
    },
  } as unknown as DOMTokenList;
  return { root: { classList }, set };
}

describe("readTheme", () => {
  it("defaults to dark on empty storage", () => {
    expect(readTheme(memoryStorage())).toBe("dark");
  });

  it("defaults to dark on an invalid value", () => {
    expect(readTheme(memoryStorage({ [THEME_KEY]: "blue" }))).toBe("dark");
  });

  it("defaults to dark when storage throws", () => {
    expect(readTheme(throwing)).toBe("dark");
  });

  it("returns a stored light theme", () => {
    expect(readTheme(memoryStorage({ [THEME_KEY]: "light" }))).toBe("light");
  });
});

describe("storeTheme", () => {
  it.each<Theme>(["dark", "light"])("round-trips %s", (theme) => {
    const storage = memoryStorage();
    storeTheme(storage, theme);
    expect(readTheme(storage)).toBe(theme);
  });

  it("ignores a throwing setItem", () => {
    expect(() => storeTheme(throwing, "light")).not.toThrow();
  });
});

describe("applyTheme", () => {
  it("adds dark for the dark theme", () => {
    const { root, set } = fakeRoot();
    applyTheme(root, "dark");
    expect(set.has("dark")).toBe(true);
  });

  it("removes dark for the light theme", () => {
    const { root, set } = fakeRoot(["dark"]);
    applyTheme(root, "light");
    expect(set.has("dark")).toBe(false);
  });
});
