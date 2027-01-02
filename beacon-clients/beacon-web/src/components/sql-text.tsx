import * as React from "react";

import { applyEditorTheme, monaco, SQL_LANGUAGE_ID } from "@/lib/monaco";
import { useTheme } from "@/lib/theme";

/** SQL text with the colors of the editor. Load it on demand, because it needs the editor code. */
export default function SqlText({ sql }: { sql: string }) {
  const { resolved, palette } = useTheme();
  const theme = `${palette}-${resolved}`;
  const [colored, setColored] = React.useState<{ sql: string; theme: string; html: string } | null>(null);

  React.useEffect(() => {
    let stopped = false;
    // The color classes in the result are different for each theme.
    applyEditorTheme(palette, resolved);
    async function color() {
      const html = await monaco.editor.colorize(sql, SQL_LANGUAGE_ID, { tabSize: 2 });
      // A copy of the selected text must have normal spaces.
      if (!stopped) setColored({ sql, theme, html: html.replace(/&#160;|\u00a0/g, " ") });
    }
    void color();
    return () => {
      stopped = true;
    };
  }, [sql, theme, palette, resolved]);

  if (colored?.sql !== sql || colored.theme !== theme) return <>{sql}</>;
  // The editor escapes the text of the statement.
  return <code dangerouslySetInnerHTML={{ __html: colored.html }} />;
}
