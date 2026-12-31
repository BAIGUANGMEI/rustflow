import { Component, Suspense, type ReactNode } from 'react';
import { useI18n } from '../../i18n';
import { EmptyState, Modal } from './Primitives';

interface Props {
  children: ReactNode;
  onClose?: () => void;
}

function Placeholder({ failed, onClose }: { failed: boolean; onClose?: () => void }) {
  const { t } = useI18n();
  const label = failed ? t('view.unavailable') : t('label.loading');
  const content = (
    <div role={failed ? 'alert' : 'status'}>
      <EmptyState
        message={failed ? t('view.recovery') : label}
        action={failed && (
          <button type="button" className="rf-btn rf-btn-primary" onClick={() => window.location.reload()}>
            {t('view.reload')}
          </button>
        )}
      />
    </div>
  );

  if (onClose) {
    return <Modal open title={label} onClose={onClose}>{content}</Modal>;
  }
  return content;
}

// A tab can outlive a server upgrade. Leave the surrounding UI usable and
// never reload automatically: there may be unsaved input elsewhere on screen.
export class Deferred extends Component<Props, { failed: boolean }> {
  state = { failed: false };

  static getDerivedStateFromError() {
    return { failed: true };
  }

  render() {
    const { children, onClose } = this.props;
    if (this.state.failed) return <Placeholder failed onClose={onClose} />;
    return (
      <Suspense fallback={<Placeholder failed={false} onClose={onClose} />}>
        {children}
      </Suspense>
    );
  }
}
