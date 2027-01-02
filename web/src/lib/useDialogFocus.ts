import { useLayoutEffect, useRef } from 'react';

const controls = 'button:not(:disabled),a[href],input:not(:disabled),textarea:not(:disabled),select:not(:disabled),summary,[tabindex]';

// The listener is local to the active dialog so portalled select menus keep their own keyboard handling.
export function useDialogFocus<T extends HTMLElement>(open: boolean) {
  const ref = useRef<T>(null);
  useLayoutEffect(() => {
    const panel = ref.current;
    if (!open || !panel) return;
    const trigger = document.activeElement;
    const targets = () => Array.from(panel.querySelectorAll<HTMLElement>(controls)).filter(
      (el) => el.tabIndex >= 0 && !el.closest('[hidden],[inert]') && el.getClientRects().length > 0
    );
    const initial = panel.querySelector<HTMLElement>('[data-initial-focus]') ?? targets()[0] ?? panel;
    initial.focus({ preventScroll: true });
    const cycle = (event: KeyboardEvent) => {
      if (event.key !== 'Tab' || event.defaultPrevented || !(event.target instanceof Element)) return;
      if (event.target.closest('[role="dialog"]') !== panel) return;
      const items = targets();
      const first = items[0] ?? panel;
      const last = items.at(-1) ?? panel;
      if (document.activeElement === panel || document.activeElement === (event.shiftKey ? first : last)) {
        event.preventDefault();
        (event.shiftKey ? last : first).focus();
      }
    };
    panel.addEventListener('keydown', cycle);
    return () => {
      panel.removeEventListener('keydown', cycle);
      if (trigger instanceof HTMLElement && trigger.isConnected) trigger.focus({ preventScroll: true });
    };
  }, [open]);
  return ref;
}
