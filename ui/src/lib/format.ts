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
