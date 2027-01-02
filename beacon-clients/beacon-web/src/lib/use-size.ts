import * as React from "react";

export interface Size {
  width: number;
  height: number;
}

/** The inner size of an element, which a chart needs before it can draw. */
export function useSize(): [React.RefObject<HTMLDivElement>, Size] {
  const ref = React.useRef<HTMLDivElement>(null);
  const [size, setSize] = React.useState<Size>({ width: 0, height: 0 });
  React.useLayoutEffect(() => {
    const element = ref.current;
    if (!element) return;
    const observer = new ResizeObserver(() =>
      setSize({ width: element.clientWidth, height: element.clientHeight }),
    );
    observer.observe(element);
    return () => observer.disconnect();
  }, []);
  return [ref, size];
}
