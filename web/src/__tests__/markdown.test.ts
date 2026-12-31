import { describe, expect, it } from 'vitest';
import { renderSafeMarkdown } from '../lib/markdown';

describe('renderSafeMarkdown', () => {
  it('renders GFM tables, fenced code blocks, and safe external links', () => {
    const md = [
      '# Title',
      '',
      '| col | val |',
      '| --- | --- |',
      '| rows | 42 |',
      '',
      '```sql',
      'SELECT 1;',
      '```',
      '',
      '[docs](https://example.com/docs)',
    ].join('\n');

    const html = renderSafeMarkdown(md);
    expect(html).toContain('<h1>Title</h1>');
    expect(html).toContain('<table>');
    expect(html).toContain('<td>42</td>');
    expect(html).toContain('<pre>');
    expect(html).toContain('SELECT 1;');
    expect(html).toContain('target="_blank"');
    expect(html).toContain('rel="noopener noreferrer"');
  });

  it('strips script tags, inline handlers, and javascript: links', () => {
    const dirty = [
      '<script>alert(1)</script>',
      '',
      '<img src="x" onerror="alert(2)">',
      '',
      '[bad](javascript:alert(3))',
      '',
      '[proto](//evil.example/phish)',
      '',
      '[local](/docs)',
    ].join('\n');

    const html = renderSafeMarkdown(dirty);
    expect(html).not.toContain('<script');
    expect(html).not.toContain('onerror');
    expect(html).not.toContain('javascript:');
    expect(html).not.toContain('//evil.example');
    expect(html).toContain('href="/docs"');
  });
});
