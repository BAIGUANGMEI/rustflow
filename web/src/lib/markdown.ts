import DOMPurify from 'dompurify';
import { marked } from 'marked';

marked.setOptions({
  gfm: true,
  breaks: true,
});

const SAFE_URL_RE = /^(?:https?:\/\/|mailto:|\/(?!\/)|#)/i;

/**
 * Renders GFM Markdown safely using marked + DOMPurify.
 * Strips dangerous HTML/JS handlers and ensures external links open safely in a new tab.
 */
export function renderSafeMarkdown(raw: string): string {
  const dirty = marked.parse(String(raw ?? ''), { async: false });
  const html = typeof dirty === 'string' ? dirty : '';
  const clean = DOMPurify.sanitize(html, {
    USE_PROFILES: { html: true },
    FORBID_TAGS: ['script', 'style', 'iframe', 'object', 'embed', 'form', 'input', 'button'],
    FORBID_ATTR: ['onerror', 'onload', 'onclick', 'onmouseover', 'style'],
  });

  if (typeof DOMParser === 'undefined') {
    return clean;
  }

  const doc = new DOMParser().parseFromString(clean, 'text/html');
  doc.querySelectorAll('a').forEach((anchor) => {
    const href = (anchor.getAttribute('href') || '').trim();
    if (!href || !SAFE_URL_RE.test(href)) {
      anchor.removeAttribute('href');
    } else if (/^https?:\/\//i.test(href)) {
      anchor.setAttribute('target', '_blank');
      anchor.setAttribute('rel', 'noopener noreferrer');
    }
  });
  return doc.body.innerHTML;
}
