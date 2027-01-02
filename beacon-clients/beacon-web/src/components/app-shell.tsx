import type { ReactNode } from "react";
import { NavLink, Outlet, useNavigate } from "react-router-dom";
import {
  Activity,
  BookOpen,
  CircleUser,
  ExternalLink,
  FileStack,
  LogOut,
  Radar,
  Server,
  ShieldCheck,
  TableProperties,
  TerminalSquare,
} from "lucide-react";

/** Public Beacon documentation site. */
const DOCS_URL = "https://maris-development.github.io/beacon/";

import { cn } from "@/lib/utils";
import { assetUrl } from "@/lib/base-path";
import { useBeaconSession } from "@/lib/beacon-context";
import { identityLabel } from "@/lib/auth";
import { QueryPanelsProvider } from "@/lib/query-panels-context";
import { ThemeToggle } from "@/components/theme-toggle";
import {
  DropdownMenu,
  DropdownMenuContent,
  DropdownMenuItem,
  DropdownMenuLabel,
  DropdownMenuSeparator,
  DropdownMenuTrigger,
} from "@/components/ui/dropdown-menu";

const NAV = [
  { to: "/query", label: "Query editor", icon: TerminalSquare },
  { to: "/tables", label: "Tables", icon: TableProperties },
  { to: "/datasets", label: "Datasets", icon: FileStack },
  { to: "/queries", label: "Queries", icon: Activity },
  { to: "/crawlers", label: "Crawlers", icon: Radar },
  { to: "/access", label: "Users & roles", icon: ShieldCheck },
  { to: "/server", label: "Server", icon: Server },
];

/** Shared look of the sidebar entries. */
const NAV_ITEM =
  "flex items-center justify-center gap-2.5 rounded-md px-2 py-1.5 text-[13px] outline-none transition-colors hover:bg-sidebar-accent hover:text-sidebar-accent-foreground focus-visible:ring-2 focus-visible:ring-ring md:justify-start";

export function AppShell() {
  const { connection, logout } = useBeaconSession();
  const navigate = useNavigate();

  function handleLogout() {
    logout();
    navigate("/login", { replace: true });
  }

  const host = connection ? hostLabel(connection.url) : "";
  const identity = identityLabel(connection);

  return (
    <div className="flex h-screen bg-background">
      {/* A narrow window shows the icons only. */}
      <aside className="flex w-14 shrink-0 flex-col border-r bg-sidebar text-sidebar-foreground md:w-56">
        <div className="flex h-12 shrink-0 items-center justify-center gap-2.5 md:justify-start md:px-4">
          <img src={assetUrl("beacon-logo-small.png")} alt="Beacon" className="h-6 w-6" />
          <span className="hidden text-sm font-semibold text-foreground md:inline">Beacon</span>
          <span className="hidden text-sm text-muted-foreground md:inline">Admin</span>
        </div>

        <nav className="flex min-h-0 flex-1 flex-col gap-0.5 overflow-y-auto p-2">
          {NAV.map(({ to, label, icon: Icon }) => (
            <NavLink
              key={to}
              to={to}
              title={label}
              aria-label={label}
              className={({ isActive }) =>
                cn(NAV_ITEM, isActive && "bg-sidebar-accent font-medium text-sidebar-accent-foreground")
              }
            >
              <Icon className="h-4 w-4 shrink-0" />
              <span className="hidden truncate md:inline">{label}</span>
            </NavLink>
          ))}
          <a
            href={DOCS_URL}
            target="_blank"
            rel="noreferrer"
            title="Documentation"
            aria-label="Documentation"
            className={cn(NAV_ITEM, "mt-auto")}
          >
            <BookOpen className="h-4 w-4 shrink-0" />
            <span className="hidden truncate md:inline">Documentation</span>
            <ExternalLink className="ml-auto hidden h-3 w-3 text-muted-foreground md:block" />
          </a>
        </nav>

        <div className="flex shrink-0 flex-col items-center gap-1 border-t p-2 md:flex-row">
          <DropdownMenu>
            <DropdownMenuTrigger asChild>
              <button
                className={cn(NAV_ITEM, "min-w-0 md:flex-1")}
                title={`${identity} on ${host}`}
                aria-label="Account"
              >
                <CircleUser className="h-4 w-4 shrink-0" />
                <span className="hidden min-w-0 flex-1 text-left md:block">
                  <span className="block truncate font-medium text-foreground">{identity}</span>
                  <span className="flex items-center gap-1.5 text-xs text-muted-foreground">
                    <span className="h-1.5 w-1.5 shrink-0 rounded-full bg-success" />
                    <span className="truncate">{host}</span>
                  </span>
                </span>
              </button>
            </DropdownMenuTrigger>
            <DropdownMenuContent side="top" align="start" className="max-w-xs">
              <DropdownMenuLabel className="font-normal">
                <div className="truncate text-sm font-medium">{identity}</div>
                <div className="break-all text-xs text-muted-foreground">{connection?.url}</div>
                {connection?.mode === "proxy" && (
                  <div className="mt-1 text-xs text-muted-foreground">
                    Authenticated by the gateway in front of Beacon.
                  </div>
                )}
              </DropdownMenuLabel>
              <DropdownMenuSeparator />
              <DropdownMenuItem onClick={handleLogout}>
                <LogOut className="h-4 w-4" />
                Sign out
              </DropdownMenuItem>
            </DropdownMenuContent>
          </DropdownMenu>
          <ThemeToggle />
        </div>
      </aside>

      <main className="flex min-h-0 min-w-0 flex-1 flex-col overflow-hidden">
        <QueryPanelsProvider>
          <Outlet />
        </QueryPanelsProvider>
      </main>
    </div>
  );
}

function hostLabel(url: string): string {
  try {
    return new URL(url).host;
  } catch {
    return url;
  }
}

/** A standard scrollable page wrapper with a title header. */
export function PageContainer({
  title,
  description,
  actions,
  children,
}: {
  title: string;
  description?: string;
  actions?: ReactNode;
  children: ReactNode;
}) {
  return (
    <div className="flex h-full min-h-0 flex-col">
      <div className="flex flex-wrap items-start justify-between gap-4 px-5 pb-3 pt-4">
        <div>
          <h1 className="text-lg font-semibold tracking-tight">{title}</h1>
          {description && <p className="mt-0.5 text-[13px] text-muted-foreground">{description}</p>}
        </div>
        {actions}
      </div>
      <div className="min-h-0 flex-1 overflow-auto px-5 pb-5 pt-1">{children}</div>
    </div>
  );
}
