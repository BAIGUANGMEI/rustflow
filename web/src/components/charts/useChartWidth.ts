import { useCallback, useState } from 'react';

// Match the SVG viewBox to its container so labels keep their size on narrow screens.
export function useChartWidth() {
  const [width, setWidth] = useState(680);
  const containerRef = useCallback((node: HTMLDivElement | null) => {
    if (!node) return;
    const observer = new ResizeObserver(([entry]) => {
      if (entry.contentRect.width > 0) setWidth(Math.round(entry.contentRect.width));
    });
    observer.observe(node);
    return () => observer.disconnect();
  }, []);
  return { containerRef, width };
}
