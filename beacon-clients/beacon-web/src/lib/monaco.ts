/**
 * The Monaco editor, assembled for one job: editing SQL.
 *
 * Imported piecewise rather than through `monaco-editor`'s main entry. That entry
 * pulls in a tokenizer for every language Monaco ships (~13 MB of source, none of
 * it SQL), and language registrations are side-effect imports a bundler cannot
 * drop. So the API comes from `editor.api`, the language from SQL's register, and
 * the editor features are named one by one — anything not listed here simply is
 * not in the bundle.
 */

import * as monaco from "monaco-editor/editor/editor.api";

import { hslToHex } from "@/lib/css-color";

// Editor features. Each is a side-effect import that registers a contribution.
import "monaco-editor/editor/contrib/bracketMatching/browser/bracketMatching.js";
import "monaco-editor/editor/contrib/clipboard/browser/clipboard.js";
import "monaco-editor/editor/contrib/comment/browser/comment.js";
import "monaco-editor/editor/contrib/contextmenu/browser/contextmenu.js";
import "monaco-editor/editor/contrib/cursorUndo/browser/cursorUndo.js";
import "monaco-editor/editor/contrib/find/browser/findController.js";
import "monaco-editor/editor/contrib/hover/browser/hoverContribution.js";
import "monaco-editor/editor/contrib/linesOperations/browser/linesOperations.js";
import "monaco-editor/editor/contrib/multicursor/browser/multicursor.js";
import "monaco-editor/editor/contrib/suggest/browser/suggestController.js";
import "monaco-editor/editor/contrib/wordOperations/browser/wordOperations.js";

// SQL: tokenizer, brackets, comment syntax.
import "monaco-editor/languages/definitions/sql/register.js";

// The one worker a SQL editor needs (diffing and basic text services). Vite
// bundles it as a real worker through the `?worker` suffix; without this Monaco
// looks for a worker URL it has no way to know.
import EditorWorker from "monaco-editor/editor/editor.worker.js?worker";

declare global {
  // eslint-disable-next-line no-var
  var MonacoEnvironment: monaco.Environment | undefined;
}

self.MonacoEnvironment = { getWorker: () => new EditorWorker() };

export const SQL_LANGUAGE_ID = "sql";

/** The token rules. The `.sql` names replace the SQL rules of the base theme. */
function codeRules(color: (name: string) => string): monaco.editor.ITokenThemeRule[] {
  const tokens: Record<string, string> = {
    "": "foreground",
    "keyword.sql": "code-keyword",
    "predefined.sql": "code-function",
    "string.sql": "code-string",
    "number.sql": "code-number",
    "operator.sql": "code-operator",
    "delimiter.sql": "code-operator",
    "comment.sql": "code-comment",
    "comment.quote.sql": "code-comment",
  };
  return Object.entries(tokens).map(([token, name]) => ({
    token,
    foreground: color(name).slice(1),
  }));
}

/**
 * Gives the editor the colors of the page, and returns the name of its theme.
 * Monaco takes no CSS variables, so this reads their values.
 */
export function applyEditorTheme(palette: string, mode: "light" | "dark"): string {
  const styles = getComputedStyle(document.documentElement);
  const color = (name: string) => hslToHex(styles.getPropertyValue(`--${name}`));
  const name = `beacon-${palette}-${mode}`;
  monaco.editor.defineTheme(name, {
    base: mode === "dark" ? "vs-dark" : "vs",
    inherit: true,
    rules: codeRules(color),
    colors: {
      // Transparent, so the editor takes the background of its panel.
      "editor.background": "#00000000",
      "editorGutter.background": "#00000000",
      "editor.lineHighlightBorder": "#00000000",
      "editor.foreground": color("foreground"),
      "editorLineNumber.foreground": color("code-comment"),
      "editorLineNumber.activeForeground": color("foreground"),
      "editorBracketHighlight.foreground1": color("code-operator"),
      "editorBracketHighlight.foreground2": color("code-keyword"),
      "editorBracketHighlight.foreground3": color("code-function"),
      "editorWidget.background": color("popover"),
      "editorWidget.border": color("border"),
      "editorSuggestWidget.foreground": color("popover-foreground"),
      "editorSuggestWidget.selectedBackground": color("accent"),
      "editorSuggestWidget.selectedForeground": color("accent-foreground"),
      "editorSuggestWidget.highlightForeground": color("code-keyword"),
      "editorSuggestWidget.focusHighlightForeground": color("code-keyword"),
    },
  });
  monaco.editor.setTheme(name);
  return name;
}

export { monaco };
