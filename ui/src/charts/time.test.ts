import { describe, expect, it } from "vitest";
import { barEnd, barTime } from "./time";

describe("barTime", () => {
  it("rounds a close up to the second that ends its bar", () => {
    expect(barTime(1704067499999)).toBe(1704067500);
    expect(barEnd(1704067499999)).toBe(1704067500000);
  });

  it("keeps a close on a whole second", () => {
    expect(barTime(1704067500000)).toBe(1704067500);
  });
});
