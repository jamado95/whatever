/**
 * LineSplitter splits text arriving in chunks into lines: a line may span chunks; `\r\n` ends a line
 * as `\n` does; the last line needs no `\n`. Blank lines are returned, so callers can count lines.
 */
export class LineSplitter {
  private rest = "";

  /** push returns the lines chunk completes. */
  push(chunk: string): string[] {
    const lines = (this.rest + chunk).split("\n");
    this.rest = lines.pop() ?? "";
    return lines.map(trimCR);
  }

  /** end returns the last line, when the text does not end with `\n`. */
  end(): string[] {
    const last = this.rest;
    this.rest = "";
    return last === "" ? [] : [trimCR(last)];
  }
}

function trimCR(line: string): string {
  return line.endsWith("\r") ? line.slice(0, -1) : line;
}
