import { describe, expect, it } from "vitest";
import { LineSplitter } from "./lines";

function split(chunks: string[]): string[] {
  const s = new LineSplitter();
  return [...chunks.flatMap((c) => s.push(c)), ...s.end()];
}

describe("LineSplitter", () => {
  it("joins a line split across chunks", () => {
    expect(split(['{"a":', '1}\n{"b"', ":2}\n"])).toEqual(['{"a":1}', '{"b":2}']);
  });

  it("ends a line at \\r\\n", () => {
    expect(split(["a\r\nb\r", "\nc\n"])).toEqual(["a", "b", "c"]);
  });

  it("returns a last line without \\n", () => {
    expect(split(["a\nb"])).toEqual(["a", "b"]);
  });

  it("returns blank lines, so they can be counted", () => {
    expect(split(["a\n\nb\n"])).toEqual(["a", "", "b"]);
  });

  it("returns nothing for empty text", () => {
    expect(split([""])).toEqual([]);
  });
});
