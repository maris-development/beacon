/** Copies text. Returns false when the browser refuses. */
export async function copyText(text: string): Promise<boolean> {
  try {
    if (navigator.clipboard) {
      await navigator.clipboard.writeText(text);
      return true;
    }
  } catch {
    // The next method can still work.
  }
  // A page on plain HTTP has no clipboard API.
  return copyWithCommand(text);
}

function copyWithCommand(text: string): boolean {
  let copied = false;
  // An open menu keeps the focus, so the selection can be another text.
  function setText(event: ClipboardEvent) {
    event.clipboardData?.setData("text/plain", text);
    event.preventDefault();
    event.stopImmediatePropagation();
    copied = event.clipboardData !== null;
  }
  const area = document.createElement("textarea");
  area.value = text;
  area.style.position = "fixed";
  area.style.opacity = "0";
  document.body.appendChild(area);
  area.select();
  window.addEventListener("copy", setText, { capture: true });
  try {
    return document.execCommand("copy") && copied;
  } catch {
    return false;
  } finally {
    window.removeEventListener("copy", setText, { capture: true });
    area.remove();
  }
}
