import { readFileSync } from "node:fs";

import { describe, expect, it } from "vitest";

import { hslToHex } from "../src/lib/css-color";
import { PALETTES } from "../src/lib/theme";

const css = ["index.css", "themes.css"]
  .map((name) => readFileSync(new URL(`../src/${name}`, import.meta.url), "utf8"))
  .join("\n");

/** The variables of the block with `selector`. */
function colorsOf(selector: string): Record<string, string> {
  const start = css.indexOf(`${selector} {`);
  expect(start, selector).toBeGreaterThan(-1);
  const block = css.slice(start, css.indexOf("}", start));
  return Object.fromEntries([...block.matchAll(/--([\w-]+): ([^;]+);/g)].map((m) => [m[1], m[2]]));
}

function luminance(parts: string): number {
  const [r, g, b] = [1, 3, 5].map((i) => {
    const value = parseInt(hslToHex(parts).slice(i, i + 2), 16) / 255;
    return value <= 0.04045 ? value / 12.92 : ((value + 0.055) / 1.055) ** 2.4;
  });
  return 0.2126 * r + 0.7152 * g + 0.0722 * b;
}

function contrast(a: string, b: string): number {
  const [low, high] = [luminance(a), luminance(b)].sort((x, y) => x - y);
  return (high + 0.05) / (low + 0.05);
}

const TEXT_ON_SURFACE = [
  ["foreground", "background"],
  ["card-foreground", "card"],
  ["popover-foreground", "popover"],
  ["primary-foreground", "primary"],
  ["primary", "background"],
  ["secondary-foreground", "secondary"],
  ["muted-foreground", "background"],
  ["muted-foreground", "muted"],
  ["accent-foreground", "accent"],
  ["destructive", "background"],
  ["success", "background"],
  ["sidebar-foreground", "sidebar"],
  ["sidebar-accent-foreground", "sidebar-accent"],
  ["code-keyword", "background"],
  ["code-function", "background"],
  ["code-string", "background"],
  ["code-number", "background"],
  ["code-operator", "background"],
  ["code-comment", "background"],
];

describe("themes", () => {
  it("converts HSL to hex", () => {
    expect(hslToHex("224 76% 48%")).toBe("#1d4fd7");
    expect(hslToHex(" 0 0% 100%")).toBe("#ffffff");
  });

  for (const { value } of PALETTES) {
    for (const prefix of ["", ".dark "]) {
      it(`has readable text in ${prefix}${value}`, () => {
        const base = colorsOf(`${prefix}[data-palette="arctic"]`);
        const own = colorsOf(`${prefix}[data-palette="${value}"]`);
        const colors = { ...base, ...own };
        const low = TEXT_ON_SURFACE.map(([text, surface]) => ({
          pair: `${text} on ${surface}`,
          ratio: contrast(colors[text], colors[surface]),
        })).filter(({ ratio }) => ratio < 4.5);
        expect(low).toEqual([]);
      });
    }
  }
});
