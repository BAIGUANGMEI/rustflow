import { lazy } from 'react';
import { fireEvent, render, screen } from '@testing-library/react';
import { afterEach, expect, it, vi } from 'vitest';
import { Deferred } from '../components/ui/Deferred';
import { I18nProvider } from '../i18n';

afterEach(() => {
  vi.restoreAllMocks();
  localStorage.removeItem('rf_lang');
});

it('keeps a delayed drawer dismissible while the module loads', () => {
  const Pending = lazy(() => new Promise<{ default: () => null }>(() => {}));
  const close = vi.fn();
  render(
    <I18nProvider>
      <Deferred onClose={close}><Pending /></Deferred>
    </I18nProvider>
  );
  expect(screen.getByRole('status')).toHaveTextContent('Loading');
  fireEvent.keyDown(window, { key: 'Escape' });
  expect(close).toHaveBeenCalledOnce();
});

it.each([
  ['en', 'Reload page'],
  ['zh', '重新加载页面'],
])('offers manual recovery in %s and lets the next route render', async (lang, label) => {
  localStorage.setItem('rf_lang', lang);
  vi.spyOn(console, 'error').mockImplementation(() => {});
  const Missing = lazy(async () => { throw new Error('missing module details'); });
  const { rerender } = render(
    <I18nProvider>
      <Deferred key="old"><Missing /></Deferred>
    </I18nProvider>
  );
  expect(await screen.findByRole('button', { name: label })).toBeInTheDocument();
  expect(screen.getByRole('alert')).not.toHaveTextContent('missing module details');
  rerender(
    <I18nProvider>
      <Deferred key="next"><div>Next page</div></Deferred>
    </I18nProvider>
  );
  expect(screen.queryByRole('alert')).not.toBeInTheDocument();
  expect(screen.getByText('Next page')).toBeInTheDocument();
});
