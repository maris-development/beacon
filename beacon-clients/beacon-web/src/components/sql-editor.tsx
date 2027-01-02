import * as React from "react";

import { applyEditorTheme, monaco, SQL_LANGUAGE_ID } from "@/lib/monaco";
import { useTheme } from "@/lib/theme";
import type { SqlErrorMark } from "@/lib/sql-error";
import { layoutSql, sameOffset } from "@/lib/sql-layout";
import { readCursor, resolveTable, tablesIn } from "@/lib/sql-scope";
import { findTarget, splitStatements, type SqlTarget } from "@/lib/sql-statements";
import { suggest, suggestClause, type Suggestion } from "@/lib/sql-suggest";
import {
  EMPTY_METADATA,
  fnDocumentation,
  fnSignature,
  useSqlMetadata,
  type SqlMetadata,
} from "@/lib/sql-completion";

/** What a parent can ask the editor to do. */
export interface SqlEditorHandle {
  /** Replaces the selection (or inserts at the cursor) and refocuses. */
  insert: (text: string) => void;
  focus: () => void;
  /** Selects a part of the text and scrolls to it. */
  select: (mark: SqlErrorMark) => void;
  /** Gives the text a clean layout. One undo brings the old text back. */
  format: () => void;
  /** The selection or the statement at the cursor, or null without one. */
  target: () => SqlTarget | null;
}

interface SqlEditorProps {
  value: string;
  onChange: (value: string) => void;
  onRun?: () => void;
  /** Gets the part that `target` returns, each time that it changes. */
  onTargetChange?: (target: SqlTarget | null) => void;
  /** The parts of the text with an error. */
  errorMarks?: readonly SqlErrorMark[];
  /** The text that shows when the user points at a mark. */
  errorText?: string;
  /** Enable metadata-aware autocomplete (default true). */
  autocomplete?: boolean;
  /**
   * Identity of the document being edited (a query tab's id).
   *
   * Each key gets its own Monaco model, so switching tabs restores that tab's
   * cursor, selection, and undo history instead of resetting the text of one
   * shared document. Omit for a standalone editor.
   */
  modelKey?: string;
}

const NO_MARKS: readonly SqlErrorMark[] = [];

function rangeOf(model: monaco.editor.ITextModel, mark: SqlErrorMark): monaco.Range {
  return monaco.Range.fromPositions(model.getPositionAt(mark.start), model.getPositionAt(mark.end));
}

function targetOf(editor: monaco.editor.ICodeEditor, statements?: ReturnType<typeof splitStatements>) {
  const model = editor.getModel();
  const selection = editor.getSelection();
  if (!model || !selection) return null;
  const cursor = {
    start: model.getOffsetAt(selection.getStartPosition()),
    end: model.getOffsetAt(selection.getEndPosition()),
  };
  return findTarget(model.getValue(), cursor, statements);
}

/** Keeps a bar next to the part that runs, when the text has more than one statement. */
function trackTarget(
  editor: monaco.editor.IStandaloneCodeEditor,
  onChange: (target: SqlTarget | null) => void,
): () => void {
  const bar = editor.createDecorationsCollection();
  let statements = splitStatements(editor.getValue());
  function update() {
    const model = editor.getModel();
    if (!model) return;
    const target = targetOf(editor, statements);
    onChange(target);
    const options = { isWholeLine: true, linesDecorationsClassName: "sql-target-bar" };
    bar.set(target && target.count > 1 ? [{ range: rangeOf(model, target), options }] : []);
  }
  function read() {
    statements = splitStatements(editor.getValue());
    update();
  }
  const listeners = [
    editor.onDidChangeModelContent(read),
    editor.onDidChangeModel(read),
    editor.onDidChangeCursorSelection(update),
  ];
  update();
  return () => listeners.forEach((listener) => listener.dispose());
}

function formatText(editor: monaco.editor.ICodeEditor) {
  const model = editor.getModel();
  const cursor = editor.getPosition();
  if (!model || !cursor) return;
  // The model can use CRLF, which the layout code does not write.
  const before = model.getValue(monaco.editor.EndOfLinePreference.LF);
  const after = layoutSql(before);
  if (after !== before) {
    const offset = model.getValueInRange(
      new monaco.Range(1, 1, cursor.lineNumber, cursor.column),
      monaco.editor.EndOfLinePreference.LF,
    ).length;
    editor.pushUndoStop();
    editor.executeEdits("format", [{ range: model.getFullModelRange(), text: after }]);
    editor.pushUndoStop();
    const lines = after.slice(0, sameOffset(before, after, offset)).split("\n");
    const position = new monaco.Position(lines.length, lines[lines.length - 1].length + 1);
    editor.setPosition(position);
    editor.revealPositionInCenterIfOutsideViewport(position);
  }
  editor.focus();
}

/**
 * The live metadata the completion provider reads.
 *
 * Monaco registers providers per *language*, once for the page, while the
 * metadata belongs to a mounted component. The provider therefore reads through
 * this box, which the mounted editor keeps current — rather than registering a
 * new provider per mount and stacking duplicate suggestions.
 */
const metadataBox: { current: SqlMetadata; enabled: boolean } = {
  current: EMPTY_METADATA,
  enabled: true,
};

/**
 * One text model per document key, kept across mounts.
 *
 * A model holds the undo stack, so it must outlive both the editor instance and
 * the React tree: navigating away from the workbench and back should not forget
 * that you can undo.
 */
const models = new Map<string, monaco.editor.ITextModel>();

function modelFor(key: string, value: string): monaco.editor.ITextModel {
  const existing = models.get(key);
  if (existing && !existing.isDisposed()) return existing;
  const model = monaco.editor.createModel(value, SQL_LANGUAGE_ID);
  models.set(key, model);
  return model;
}

/** Forgets a document — called when its tab is closed. */
export function disposeEditorModel(key: string) {
  const model = models.get(key);
  models.delete(key);
  model?.dispose();
}

function toCompletionItem(
  suggestion: Suggestion,
  place: number,
  target: { range: monaco.Range; filterText: string },
): monaco.languages.CompletionItem {
  const { CompletionItemKind, CompletionItemInsertTextRule } = monaco.languages;
  const base = {
    ...target,
    label: suggestion.label,
    insertText: suggestion.insert,
    sortText: String(place).padStart(6, "0"),
  };
  switch (suggestion.kind) {
    case "column": {
      const { table, column } = suggestion;
      const description = table ? `${table} · ${column.dataType}` : column.dataType;
      return {
        ...base,
        label: { label: suggestion.label, description },
        kind: CompletionItemKind.Field,
        documentation: column.comment || undefined,
      };
    }
    case "table":
      return { ...base, kind: CompletionItemKind.Struct, detail: "table" };
    case "function":
      return {
        ...base,
        kind: CompletionItemKind.Function,
        detail: suggestion.fn.returnType ?? "function",
        documentation: { value: fnDocumentation(suggestion.fn) },
        // Insert the call and leave the cursor between the parentheses.
        insertTextRules: CompletionItemInsertTextRule.InsertAsSnippet,
      };
    case "clause":
      return {
        ...base,
        label: { label: suggestion.label, description: suggestion.detail },
        kind: CompletionItemKind.Snippet,
      };
    case "keyword":
      return { ...base, kind: CompletionItemKind.Keyword };
  }
}

/** The pause in the typing before the columns of new tables load. */
const PRELOAD_MS = 300;

let providersRegistered = false;

function registerProviders() {
  if (providersRegistered) return;
  providersRegistered = true;

  monaco.languages.registerCompletionItemProvider(SQL_LANGUAGE_ID, {
    triggerCharacters: [".", '"', " ", "("],
    async provideCompletionItems(
      model: monaco.editor.ITextModel,
      position: monaco.Position,
      trigger: monaco.languages.CompletionContext,
    ) {
      if (!metadataBox.enabled) return { suggestions: [] };
      const offset = model.getOffsetAt(position);
      const context = readCursor(model.getValue(), offset);
      if (!context) return { suggestions: [] };
      // A space or a bracket opens the list only for a join or a GROUP BY. Inside quotes, it is text.
      const clauseOnly = [" ", "("].includes(trigger.triggerCharacter ?? "") && !context.quoted;
      const found = await (clauseOnly ? suggestClause : suggest)(context, metadataBox.current);
      if (model.isDisposed()) return { suggestions: [] };
      const end = model.getPositionAt(context.end);
      const suggestions = found.map((suggestion, i) => {
        const start = model.getPositionAt(suggestion.start);
        return toCompletionItem(suggestion, i, {
          range: monaco.Range.fromPositions(start, end),
          // The list is already filtered and sorted, so each item matches the typed text.
          filterText: model.getValueInRange(monaco.Range.fromPositions(start, position)),
        });
      });
      // The list is a part of all matches, so each key needs a new one.
      return { suggestions, incomplete: true };
    },
  });

  // The signature of the function being called, shown while typing its arguments.
  monaco.languages.registerSignatureHelpProvider(SQL_LANGUAGE_ID, {
    signatureHelpTriggerCharacters: ["(", ","],
    provideSignatureHelp(model: monaco.editor.ITextModel, position: monaco.Position) {
      const line = model.getValueInRange({
        startLineNumber: position.lineNumber,
        startColumn: 1,
        endLineNumber: position.lineNumber,
        endColumn: position.column,
      });
      // The nearest unclosed call to the left of the cursor.
      const call = /([A-Za-z_]\w*)\s*\([^()]*$/.exec(line);
      const fn = call && metadataBox.current.functions.find((f) => f.name === call[1]);
      if (!call || !fn) return null;
      return {
        value: {
          signatures: [
            {
              label: fnSignature(fn),
              documentation: { value: fnDocumentation(fn) },
              parameters: fn.params.map((p) => ({
                label: p.dataType ? `${p.name}: ${p.dataType}` : p.name,
                documentation: p.description,
              })),
            },
          ],
          activeSignature: 0,
          // Which argument the cursor is in: one per comma since the open paren.
          activeParameter: (line.slice(call.index).match(/,/g) ?? []).length,
        },
        dispose: () => {},
      };
    },
  });
}

/**
 * Monaco SQL editor with metadata-aware autocomplete. Cmd/Ctrl+Enter runs.
 *
 * Monaco is imperative and long-lived: the instance is created once for the
 * component's lifetime and mutated afterwards, so state changes are pushed into
 * it rather than re-rendering it. Callbacks live in refs so a parent re-render
 * never tears the editor down.
 */
export const SqlEditor = React.forwardRef<SqlEditorHandle, SqlEditorProps>(
  (
    {
      value,
      onChange,
      onRun,
      onTargetChange,
      errorMarks = NO_MARKS,
      errorText = "",
      autocomplete = true,
      modelKey,
    },
    ref,
  ) => {
    const { resolved, palette } = useTheme();
    const metadata = useSqlMetadata(autocomplete);

    const container = React.useRef<HTMLDivElement>(null);
    const editorRef = React.useRef<monaco.editor.IStandaloneCodeEditor | null>(null);
    const onChangeRef = React.useRef(onChange);
    const onRunRef = React.useRef(onRun);
    const onTargetRef = React.useRef(onTargetChange);
    onChangeRef.current = onChange;
    onRunRef.current = onRun;
    onTargetRef.current = onTargetChange;

    // Publish the metadata for the shared provider to read.
    metadataBox.current = metadata;
    metadataBox.enabled = autocomplete;

    React.useEffect(() => {
      if (!container.current) return;
      registerProviders();

      const editor = monaco.editor.create(container.current, {
        model: modelKey ? modelFor(modelKey, value) : monaco.editor.createModel(value, SQL_LANGUAGE_ID),
        theme: applyEditorTheme(palette, resolved),
        automaticLayout: true,
        minimap: { enabled: false },
        scrollBeyondLastLine: false,
        renderLineHighlight: "none",
        fontSize: 13,
        fontFamily:
          "ui-monospace, SFMono-Regular, Menlo, Monaco, Consolas, 'Liberation Mono', monospace",
        padding: { top: 8, bottom: 8 },
        tabSize: 2,
        scrollbar: { verticalScrollbarSize: 10, horizontalScrollbarSize: 10 },
        overviewRulerLanes: 0,
        // Suggestions come from our provider; the word-based ones would offer
        // every token in the document, which is noise next to real metadata.
        wordBasedSuggestions: "off",
        // Take input through the hidden textarea rather than the experimental
        // EditContext path. EditContext leaves that textarea `readonly`, which
        // means synthetic key events — browser automation, and some assistive
        // and IME tooling — reach a dead element and type nothing.
        editContext: false,
        quickSuggestions: autocomplete,
        suggestOnTriggerCharacters: autocomplete,
      });
      editorRef.current = editor;

      const changed = editor.onDidChangeModelContent(() => {
        onChangeRef.current(editor.getValue());
      });
      const stopTracking = trackTarget(editor, (target) => onTargetRef.current?.(target));
      // `addCommand` rather than a keydown handler: it takes precedence over
      // Monaco's own bindings and does not fire while the suggest widget owns
      // the keystroke.
      editor.addCommand(monaco.KeyMod.CtrlCmd | monaco.KeyCode.Enter, () => {
        onRunRef.current?.();
      });

      editor.addAction({
        id: "beacon.format",
        label: "Format SQL",
        keybindings: [monaco.KeyMod.Shift | monaco.KeyMod.Alt | monaco.KeyCode.KeyF],
        contextMenuGroupId: "1_modification",
        run: formatText,
      });

      return () => {
        changed.dispose();
        stopTracking();
        // A keyed model belongs to its tab and is disposed when that tab closes;
        // an unkeyed one belongs to this editor and goes with it.
        const model = editor.getModel();
        editor.dispose();
        if (model && ![...models.values()].includes(model)) model.dispose();
        editorRef.current = null;
      };
      // Created once; `value`, theme, and options are pushed in by the effects
      // below rather than by rebuilding the editor.
      // eslint-disable-next-line react-hooks/exhaustive-deps
    }, []);

    // Switching tabs swaps the model, which carries that tab's text, cursor and
    // undo stack with it.
    React.useEffect(() => {
      const editor = editorRef.current;
      if (!editor || !modelKey) return;
      const model = modelFor(modelKey, value);
      if (editor.getModel() !== model) {
        editor.setModel(model);
        editor.focus();
      }
    }, [modelKey, value]);

    // Push a value the parent changed (a saved query loaded, say) into the model,
    // but never one that merely echoes what the user just typed — that would
    // reset the cursor on every keystroke.
    React.useEffect(() => {
      const editor = editorRef.current;
      if (editor && value !== editor.getValue()) editor.setValue(value);
    }, [value]);

    // After the two effects above, the model has the text of the marks.
    React.useEffect(() => {
      const model = editorRef.current?.getModel();
      if (!model) return;
      const markers = errorMarks.map((mark) => ({
        ...rangeOf(model, mark),
        message: errorText,
        severity: monaco.MarkerSeverity.Error,
      }));
      monaco.editor.setModelMarkers(model, "beacon", markers);
    }, [errorMarks, errorText, modelKey]);

    // The columns are in memory before the user types the first one.
    React.useEffect(() => {
      if (!autocomplete) return;
      const timer = setTimeout(() => {
        for (const { path } of tablesIn(value)) {
          const table = resolveTable(path, metadata.tree);
          if (table) void metadata.loadSchema(table);
        }
      }, PRELOAD_MS);
      return () => clearTimeout(timer);
    }, [value, metadata, autocomplete]);

    React.useEffect(() => {
      applyEditorTheme(palette, resolved);
    }, [palette, resolved]);

    React.useEffect(() => {
      editorRef.current?.updateOptions({
        quickSuggestions: autocomplete,
        suggestOnTriggerCharacters: autocomplete,
      });
    }, [autocomplete]);

    React.useImperativeHandle(
      ref,
      () => ({
        insert(text: string) {
          const editor = editorRef.current;
          if (!editor) return;
          const selection = editor.getSelection();
          if (!selection) return;
          editor.executeEdits("insert", [{ range: selection, text, forceMoveMarkers: true }]);
          editor.focus();
        },
        focus() {
          editorRef.current?.focus();
        },
        format() {
          if (editorRef.current) formatText(editorRef.current);
        },
        target() {
          return editorRef.current && targetOf(editorRef.current);
        },
        select(mark: SqlErrorMark) {
          const editor = editorRef.current;
          const model = editor?.getModel();
          if (!editor || !model) return;
          const range = rangeOf(model, mark);
          editor.setSelection(range);
          editor.revealRangeInCenterIfOutsideViewport(range);
          editor.focus();
        },
      }),
      [],
    );

    return <div ref={container} className="h-full w-full" />;
  },
);
SqlEditor.displayName = "SqlEditor";
