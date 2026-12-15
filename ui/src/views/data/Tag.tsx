import type { ReactNode } from "react";
import { Badge } from "@/components/ui/badge";

/** Tag is a small muted label beside a name, for what sets it apart; hint explains it on hover. */
export function Tag({ hint, children }: { hint: string; children: ReactNode }) {
  return (
    <Badge variant="outline" title={hint} className="px-1.5 font-normal text-muted-foreground">
      {children}
    </Badge>
  );
}
