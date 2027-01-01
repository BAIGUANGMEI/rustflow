import { useState } from 'react';
import { Clock3 } from 'lucide-react';
import { useWorkbench } from '../context/WorkbenchContext';
import { useI18n } from '../i18n';
import type { WaitTarget } from '../lib/waits';
import { WaitDetail } from './WaitDetail';

export function SuspendedWait({ target }: { target: WaitTarget }) {
  const { t } = useI18n();
  const { authVersion } = useWorkbench();
  const [opened, setOpened] = useState<number | null>(null);
  const expanded = opened === authVersion;
  return (
    <section className="rf-card mb-4 text-sm">
      <div className="flex flex-wrap items-center gap-2 px-4 py-3">
        <Clock3 className="size-4 text-[var(--accent)]" />
        <span className="text-[var(--text-secondary)]">{t('wait.paused')}</span>
        <code className="min-w-0 flex-1 break-all">{target.key}</code>
        <button type="button" className="rf-btn rf-btn-secondary rf-btn-sm" aria-expanded={expanded}
          onClick={() => setOpened(expanded ? null : authVersion)}>
          {t(expanded ? 'wait.hide' : 'wait.inspect')}
        </button>
      </div>
      {expanded && <WaitDetail target={target} />}
    </section>
  );
}
