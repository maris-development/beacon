import { Monitor, Moon, Sun } from "lucide-react";

import { PALETTES, useTheme, type Theme } from "@/lib/theme";
import {
  DropdownMenu,
  DropdownMenuCheck,
  DropdownMenuContent,
  DropdownMenuItem,
  DropdownMenuLabel,
  DropdownMenuSeparator,
  DropdownMenuTrigger,
} from "@/components/ui/dropdown-menu";

const OPTIONS: { value: Theme; label: string; icon: typeof Sun }[] = [
  { value: "light", label: "Light", icon: Sun },
  { value: "dark", label: "Dark", icon: Moon },
  { value: "system", label: "System", icon: Monitor },
];

const LABEL = "text-xs font-medium text-muted-foreground";

/** Sidebar control for the color theme, and for the light, dark or system mode. */
export function ThemeToggle() {
  const { theme, resolved, setTheme, palette, setPalette } = useTheme();

  return (
    <DropdownMenu>
      <DropdownMenuTrigger asChild>
        <button
          className="flex h-8 w-8 shrink-0 items-center justify-center rounded-md text-sidebar-foreground outline-none transition-colors hover:bg-sidebar-accent hover:text-sidebar-accent-foreground focus-visible:ring-2 focus-visible:ring-ring"
          aria-label="Change theme"
          title="Theme"
        >
          {resolved === "dark" ? <Moon className="h-4 w-4" /> : <Sun className="h-4 w-4" />}
        </button>
      </DropdownMenuTrigger>
      <DropdownMenuContent align="end">
        <DropdownMenuLabel className={LABEL}>Theme</DropdownMenuLabel>
        {PALETTES.map(({ value, label }) => (
          <DropdownMenuItem
            key={value}
            // The menu stays open, so the user can compare the themes.
            onSelect={(event) => event.preventDefault()}
            onClick={() => setPalette(value)}
          >
            <span
              data-palette={value}
              className="flex h-4 w-7 overflow-hidden rounded-sm border"
              aria-hidden
            >
              <span className="flex-1 bg-sidebar" />
              <span className="flex-1 bg-primary" />
            </span>
            {label}
            {palette === value && <DropdownMenuCheck className="ml-auto" aria-label="Selected" />}
          </DropdownMenuItem>
        ))}
        <DropdownMenuSeparator />
        <DropdownMenuLabel className={LABEL}>Mode</DropdownMenuLabel>
        {OPTIONS.map(({ value, label, icon: Icon }) => (
          <DropdownMenuItem
            key={value}
            onSelect={(event) => event.preventDefault()}
            onClick={() => setTheme(value)}
          >
            <Icon className="h-4 w-4" />
            {label}
            {theme === value && <DropdownMenuCheck className="ml-auto" aria-label="Selected" />}
          </DropdownMenuItem>
        ))}
      </DropdownMenuContent>
    </DropdownMenu>
  );
}
