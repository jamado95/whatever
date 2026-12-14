import { barEnd } from "@/charts/time";

/** formatTime shows ms since the epoch in UTC, to the second: `2024-01-01 00:04:59`. */
export function formatTime(ms: number): string {
  return new Date(ms).toISOString().slice(0, 19).replace("T", " ");
}

/** formatBytes shows a size in B, KB, MB or GB, decimal. */
export function formatBytes(n: number): string {
  if (n < 1000) return `${n} B`;
  const units = ["KB", "MB", "GB"];
  let v = n;
  let u = -1;
  while (v >= 1000 && u < units.length - 1) {
    v /= 1000;
    u++;
  }
  return `${v < 10 ? v.toFixed(1) : Math.round(v)} ${units[u]}`;
}

/** formatCount groups a count's thousands: `43,400`. */
export function formatCount(n: number): string {
  return n.toLocaleString("en-US");
}

/** formatClose shows a close time as its bar's end (charts/time.ts), UTC, to the second. */
export function formatClose(closeMs: number): string {
  return formatTime(barEnd(closeMs));
}

/** formatValue shows v to `digits` significant digits, whole above them; NaN as a dash. */
export function formatValue(v: number, digits = 4): string {
  if (Number.isNaN(v)) return "—";
  if (Math.abs(v) >= 10 ** digits) return Math.round(v).toString();
  return String(Number(v.toPrecision(digits)));
}

/** formatPrice shows a price with cents, or to 4 significant digits below 1. */
export function formatPrice(v: number): string {
  if (Number.isNaN(v)) return "—";
  return Math.abs(v) >= 1 ? v.toFixed(2) : formatValue(v);
}

const UTC_RE = /^(\d{4})-(\d{2})-(\d{2})(?:[ T](\d{2}):(\d{2})(?::(\d{2}))?)?$/;

/** parseUtc reads `YYYY-MM-DD`, `YYYY-MM-DD HH:MM` or `YYYY-MM-DD HH:MM:SS` in UTC, to ms; else null. */
export function parseUtc(text: string): number | null {
  const m = UTC_RE.exec(text.trim());
  if (!m) return null;
  const [y, mo, d, h, mi, s] = m.slice(1).map((x) => Number(x ?? 0)) as [
    number,
    number,
    number,
    number,
    number,
    number,
  ];
  const ms = Date.UTC(y, mo - 1, d, h, mi, s);
  const t = new Date(ms);
  const same =
    t.getUTCFullYear() === y &&
    t.getUTCMonth() === mo - 1 &&
    t.getUTCDate() === d &&
    t.getUTCHours() === h &&
    t.getUTCMinutes() === mi &&
    t.getUTCSeconds() === s;
  return same ? ms : null;
}
