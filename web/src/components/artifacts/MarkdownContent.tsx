import { useMemo } from 'react';
import { renderSafeMarkdown } from '../../lib/markdown';

export default function MarkdownContent({ data }: { data: unknown }) {
  const html = useMemo(() => {
    const raw =
      typeof data === 'string'
        ? data
        : data && typeof data === 'object' && 'markdown' in data
          ? String(data.markdown ?? '')
          : JSON.stringify(data, null, 2);
    return renderSafeMarkdown(raw);
  }, [data]);

  return <div className="rf-markdown overflow-x-auto" dangerouslySetInnerHTML={{ __html: html }} />;
}
