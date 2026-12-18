import { BanIcon, MinusIcon } from "lucide-react";
import { Fragment } from "react";
import { Button } from "@/components/ui/button";
import {
  DropdownMenu,
  DropdownMenuCheckboxItem,
  DropdownMenuContent,
  DropdownMenuGroup,
  DropdownMenuItem,
  DropdownMenuSeparator,
  DropdownMenuSub,
  DropdownMenuSubContent,
  DropdownMenuSubTrigger,
  DropdownMenuTrigger,
} from "@/components/ui/dropdown-menu";
import { formatValue } from "@/lib/format";
import { type FeatureGroup, groupDrawn, PRICE, VOLUME } from "./layout";

/** Partner is a pair's partner as the menu lists it. */
export interface Partner {
  key: string; // series key
  label: string;
  value: number;
}

const keepOpen = (e: Event) => e.preventDefault();

/**
 * FeatureMenu picks the composed IDs, and volume, the chart draws, grouped by pane. A pane's title
 * leaves out all of its features when any is drawn, else draws them all; a stop sign marks a pane
 * with none drawn. A pair with more than one partner has a submenu picking its partners, listed as
 * `partners` gives them.
 */
export function FeatureMenu({
  groups,
  off,
  volume,
  partners,
  onFeature,
  onPartners,
  onVolume,
}: {
  groups: FeatureGroup[];
  off: ReadonlySet<string>; // composed IDs and partners' series keys
  volume: boolean;
  partners: (feature: string) => Partner[];
  onFeature: (id: string, on: boolean) => void;
  onPartners: (keys: string[], on: boolean) => void;
  onVolume: (on: boolean) => void;
}) {
  const count = groups.reduce((n, g) => n + g.features.filter((f) => !off.has(f.id)).length, 0);
  const total = groups.reduce((n, g) => n + g.features.length, 0);
  return (
    <DropdownMenu>
      <DropdownMenuTrigger asChild>
        <Button variant="outline" size="sm">
          Features {count}/{total}
        </Button>
      </DropdownMenuTrigger>
      <DropdownMenuContent
        align="start"
        className="max-h-[70vh] w-max max-w-[90vw] overflow-y-auto"
      >
        {groups.map((g) => {
          const drawn = groupDrawn(g, off);
          const name = g.pane === PRICE ? "price" : g.pane;
          return (
            <DropdownMenuGroup key={g.pane}>
              <DropdownMenuItem
                title={`${drawn === "none" ? "Draw" : "Leave out"} every ${name} feature`}
                onSelect={(e) => {
                  keepOpen(e);
                  for (const f of g.features) onFeature(f.id, drawn === "none");
                }}
                className="pr-8 text-xs font-medium text-muted-foreground"
              >
                {name}
                <span className="pointer-events-none absolute right-2 flex items-center">
                  {drawn === "none" ? (
                    <BanIcon className="text-destructive" />
                  ) : drawn === "some" ? (
                    <MinusIcon />
                  ) : (
                    // What a click does, under the pointer.
                    <BanIcon className="opacity-0 group-data-highlighted/dropdown-menu-item:opacity-50" />
                  )}
                </span>
              </DropdownMenuItem>
              {g.features.map((f) => (
                <Fragment key={f.id}>
                  <DropdownMenuCheckboxItem
                    checked={!off.has(f.id)}
                    onCheckedChange={(on) => onFeature(f.id, on)}
                    onSelect={keepOpen}
                  >
                    <span className="font-mono text-xs whitespace-nowrap">{f.id}</span>
                    {f.type === null && (
                      <span className="text-xs whitespace-nowrap text-muted-foreground">
                        unknown type
                      </span>
                    )}
                  </DropdownMenuCheckboxItem>
                  {f.partners.length > 1 && (
                    <DropdownMenuSub>
                      <DropdownMenuSubTrigger className="pl-4 text-xs text-muted-foreground">
                        partners {f.partners.filter((k) => !off.has(k)).length}/{f.partners.length}
                      </DropdownMenuSubTrigger>
                      <DropdownMenuSubContent className="max-h-[70vh] w-max overflow-y-auto">
                        <PartnerItems
                          keys={f.partners}
                          list={() => partners(f.id)}
                          off={off}
                          onPartners={onPartners}
                        />
                      </DropdownMenuSubContent>
                    </DropdownMenuSub>
                  )}
                </Fragment>
              ))}
            </DropdownMenuGroup>
          );
        })}
        <DropdownMenuSeparator />
        <DropdownMenuCheckboxItem checked={volume} onCheckedChange={onVolume} onSelect={keepOpen}>
          {VOLUME}
        </DropdownMenuCheckboxItem>
      </DropdownMenuContent>
    </DropdownMenu>
  );
}

/** PartnerItems are a pair's partners, as `list` gives them when the submenu opens, and All and None. */
function PartnerItems({
  keys,
  list,
  off,
  onPartners,
}: {
  keys: string[];
  list: () => Partner[];
  off: ReadonlySet<string>;
  onPartners: (keys: string[], on: boolean) => void;
}) {
  return (
    <>
      {(["All", "None"] as const).map((label) => (
        <DropdownMenuItem
          key={label}
          onSelect={(e) => {
            keepOpen(e);
            onPartners(keys, label === "All");
          }}
        >
          {label}
        </DropdownMenuItem>
      ))}
      <DropdownMenuSeparator />
      {list().map((p) => (
        <DropdownMenuCheckboxItem
          key={p.key}
          checked={!off.has(p.key)}
          onCheckedChange={(on) => onPartners([p.key], on)}
          onSelect={keepOpen}
          textValue={p.label}
        >
          <span className="font-mono text-xs whitespace-nowrap">{p.label}</span>
          <span className="ml-auto pl-3 text-xs tabular-nums text-muted-foreground">
            {formatValue(p.value)}
          </span>
        </DropdownMenuCheckboxItem>
      ))}
    </>
  );
}
