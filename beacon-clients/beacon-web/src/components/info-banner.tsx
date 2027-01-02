import type { ReactNode } from "react";

/** A short, quiet note that explains what a page or concept is and does. */
export function InfoBanner({ children }: { children: ReactNode }) {
  return (
    <p className="mb-5 max-w-4xl text-sm leading-relaxed text-muted-foreground [&_a]:text-foreground [&_a]:underline [&_a]:underline-offset-4 [&_strong]:font-medium [&_strong]:text-foreground">
      {children}
    </p>
  );
}
