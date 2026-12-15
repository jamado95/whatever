import type { StreamName } from "@/model/streamName";
import { Tag } from "./Tag";

/** StreamTags is what follows a stream's symbol and timeframe: nothing for most direct streams. */
export function StreamTags({ name }: { name: StreamName | undefined }) {
  if (!name) return null;
  return (
    <>
      {name.rolling && (
        <Tag
          hint={`${name.timeframe} window, rolling on every ${name.rolling} bar of ${name.source}`}
        >
          rolling {name.rolling}
        </Tag>
      )}
      {name.provider && <Tag hint="provider">{name.provider}</Tag>}
    </>
  );
}
