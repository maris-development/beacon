/** Converts the HSL parts of a CSS variable, such as `224 76% 48%`, to a hex color. */
export function hslToHex(parts: string): string {
  const [hue, saturation, light] = parts.trim().split(/\s+/).map(parseFloat);
  const l = light / 100;
  const range = (saturation / 100) * Math.min(l, 1 - l);
  const channel = (offset: number) => {
    const k = (offset + hue / 30) % 12;
    const value = l - range * Math.max(-1, Math.min(k - 3, 9 - k, 1));
    return Math.round(value * 255).toString(16).padStart(2, "0");
  };
  return `#${channel(0)}${channel(8)}${channel(4)}`;
}
