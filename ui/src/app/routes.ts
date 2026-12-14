import type { LucideIcon } from "lucide-react";
import { ChartCandlestick, FlaskConical, SlidersHorizontal } from "lucide-react";
import type { ComponentType } from "react";
import { ConfigPage } from "@/views/config/ConfigPage";
import { DataPage } from "@/views/data/DataPage";
import { StudiesPage } from "@/views/studies/StudiesPage";

/** ViewGroup places a view in the sidebar: the main views, or the secondary ones below them. */
export type ViewGroup = "main" | "secondary";

export interface View {
  path: string;
  title: string;
  icon: LucideIcon;
  group: ViewGroup;
  Component: ComponentType;
}

/** VIEWS lists the app's views, in sidebar order; the sidebar and the router both read it. */
export const VIEWS: readonly View[] = [
  { path: "/data", title: "Data", icon: ChartCandlestick, group: "main", Component: DataPage },
  {
    path: "/studies",
    title: "Studies",
    icon: FlaskConical,
    group: "main",
    Component: StudiesPage,
  },
  {
    path: "/config",
    title: "Config",
    icon: SlidersHorizontal,
    group: "secondary",
    Component: ConfigPage,
  },
];

/** DEFAULT_PATH is where `/` and unknown paths land. */
export const DEFAULT_PATH = "/data";
