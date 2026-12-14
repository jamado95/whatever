import { Button } from "@/components/ui/button";
import {
  DropdownMenu,
  DropdownMenuCheckboxItem,
  DropdownMenuContent,
  DropdownMenuGroup,
  DropdownMenuLabel,
  DropdownMenuSeparator,
  DropdownMenuTrigger,
} from "@/components/ui/dropdown-menu";
import { type FeatureGroup, PRICE, VOLUME } from "./layout";

/** FeatureMenu picks the composed IDs, and volume, the chart draws, grouped by pane. */
export function FeatureMenu({
  groups,
  off,
  volume,
  onFeature,
  onVolume,
}: {
  groups: FeatureGroup[];
  off: ReadonlySet<string>;
  volume: boolean;
  onFeature: (id: string, on: boolean) => void;
  onVolume: (on: boolean) => void;
}) {
  const count = groups.reduce((n, g) => n + g.features.filter((f) => !off.has(f.id)).length, 0);
  const total = groups.reduce((n, g) => n + g.features.length, 0);
  const keepOpen = (e: Event) => e.preventDefault();
  return (
    <DropdownMenu>
      <DropdownMenuTrigger asChild>
        <Button variant="outline" size="sm">
          Features {count}/{total}
        </Button>
      </DropdownMenuTrigger>
      <DropdownMenuContent align="start" className="max-h-[70vh] overflow-y-auto">
        {groups.map((g) => (
          <DropdownMenuGroup key={g.pane}>
            <DropdownMenuLabel className="text-xs text-muted-foreground">
              {g.pane === PRICE ? "price" : g.pane}
            </DropdownMenuLabel>
            {g.features.map((f) => (
              <DropdownMenuCheckboxItem
                key={f.id}
                checked={!off.has(f.id)}
                onCheckedChange={(on) => onFeature(f.id, on)}
                onSelect={keepOpen}
              >
                <span className="font-mono text-xs">{f.id}</span>
                <span className="text-xs text-muted-foreground">{f.type ?? "unknown type"}</span>
              </DropdownMenuCheckboxItem>
            ))}
          </DropdownMenuGroup>
        ))}
        <DropdownMenuSeparator />
        <DropdownMenuCheckboxItem checked={volume} onCheckedChange={onVolume} onSelect={keepOpen}>
          {VOLUME}
        </DropdownMenuCheckboxItem>
      </DropdownMenuContent>
    </DropdownMenu>
  );
}
