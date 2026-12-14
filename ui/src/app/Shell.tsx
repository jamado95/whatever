import { Moon, Sun } from "lucide-react";
import { NavLink, Outlet, useLocation } from "react-router";
import {
  Sidebar,
  SidebarContent,
  SidebarFooter,
  SidebarGroup,
  SidebarGroupContent,
  SidebarHeader,
  SidebarInset,
  SidebarMenu,
  SidebarMenuButton,
  SidebarMenuItem,
  SidebarProvider,
  SidebarRail,
  SidebarSeparator,
  SidebarTrigger,
  useSidebar,
} from "@/components/ui/sidebar";
import { VIEWS, type View, type ViewGroup } from "./routes";
import { useTheme } from "./ThemeProvider";

/** Shell lays out the app: the sidebar, and a header over the active view. Fills the viewport. */
export function Shell() {
  const { pathname } = useLocation();
  const view = VIEWS.find((v) => v.path === pathname);

  return (
    <SidebarProvider className="h-svh overflow-hidden">
      <AppSidebar pathname={pathname} />
      <SidebarInset className="min-w-0">
        <header className="flex h-12 shrink-0 items-center gap-2 border-b px-3">
          <SidebarTrigger />
          <h1 className="text-sm font-medium">{view?.title}</h1>
        </header>
        <div className="min-h-0 flex-1 overflow-auto p-6">
          <Outlet />
        </div>
      </SidebarInset>
    </SidebarProvider>
  );
}

function AppSidebar({ pathname }: { pathname: string }) {
  return (
    <Sidebar collapsible="icon">
      <SidebarHeader>
        <span className="truncate px-2 py-1 text-sm font-semibold group-data-[collapsible=icon]:hidden">
          whatever
        </span>
      </SidebarHeader>
      <SidebarContent>
        <NavGroup group="main" pathname={pathname} />
        <SidebarSeparator className="mx-0" />
        <NavGroup group="secondary" pathname={pathname} />
      </SidebarContent>
      <SidebarFooter>
        <SidebarMenu>
          <SidebarMenuItem>
            <ThemeToggle />
          </SidebarMenuItem>
        </SidebarMenu>
      </SidebarFooter>
      <SidebarRail />
    </Sidebar>
  );
}

function NavGroup({ group, pathname }: { group: ViewGroup; pathname: string }) {
  return (
    <SidebarGroup>
      <SidebarGroupContent>
        <SidebarMenu>
          {VIEWS.filter((v) => v.group === group).map((v) => (
            <NavItem key={v.path} view={v} active={v.path === pathname} />
          ))}
        </SidebarMenu>
      </SidebarGroupContent>
    </SidebarGroup>
  );
}

function NavItem({ view, active }: { view: View; active: boolean }) {
  const { isMobile, setOpenMobile } = useSidebar();
  const Icon = view.icon;

  return (
    <SidebarMenuItem>
      <SidebarMenuButton asChild isActive={active} tooltip={view.title}>
        <NavLink to={view.path} onClick={() => isMobile && setOpenMobile(false)}>
          <Icon />
          <span>{view.title}</span>
        </NavLink>
      </SidebarMenuButton>
    </SidebarMenuItem>
  );
}

function ThemeToggle() {
  const { theme, setTheme } = useTheme();
  const next = theme === "dark" ? "light" : "dark";
  const label = next === "light" ? "Light theme" : "Dark theme";

  return (
    <SidebarMenuButton tooltip={label} onClick={() => setTheme(next)}>
      {next === "light" ? <Sun /> : <Moon />}
      <span>{label}</span>
    </SidebarMenuButton>
  );
}
