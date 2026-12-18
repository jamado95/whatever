import { describe, expect, it } from "vitest";
import { lineDash } from "./theme";

describe("lineDash", () => {
  it("is solid through the palette, then dashed, then dotted, then over again", () => {
    expect([0, 7, 8, 16, 24].map((slot) => lineDash("line", slot))).toEqual([
      "solid",
      "solid",
      "dashed",
      "dotted",
      "solid",
    ]);
  });

  it("follows the overlay palette's length", () => {
    expect([4, 5].map((slot) => lineDash("overlay", slot))).toEqual(["solid", "dashed"]);
  });
});
