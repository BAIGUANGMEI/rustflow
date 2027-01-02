import * as RadixSelect from '@radix-ui/react-select';
import { Check, ChevronDown, ChevronUp } from 'lucide-react';

export interface SelectOption {
  value: string;
  label: string;
  description?: string;
  disabled?: boolean;
}

export interface SelectProps {
  value: string;
  onValueChange: (value: string) => void;
  options: SelectOption[];
  placeholder?: string;
  ariaLabel?: string;
  id?: string;
  disabled?: boolean;
  size?: 'xs' | 'sm' | 'md';
  className?: string;
  contentClassName?: string;
}

// Radix Select.Item forbids value="", so map explicit empty-string options to a sentinel.
const EMPTY_SENTINEL = '__rf_empty__';

const SIZE_CLASSES: Record<'xs' | 'sm' | 'md', string> = {
  xs: 'rf-control-xs px-2.5 rounded-lg',
  sm: 'rf-control-sm px-3 rounded-lg',
  md: 'px-3 rounded-lg',
};

export function Select({
  value,
  onValueChange,
  options,
  placeholder = 'Select…',
  ariaLabel,
  id,
  disabled = false,
  size = 'md',
  className = '',
  contentClassName = '',
}: SelectProps) {
  const effectiveOptions =
    value !== '' && !options.some((opt) => opt.value === value)
      ? [{ value, label: value }, ...options]
      : options;
  const hasEmptyOption = effectiveOptions.some((opt) => opt.value === '');
  const radixValue = value === '' ? (hasEmptyOption ? EMPTY_SENTINEL : '') : value;

  return (
    <RadixSelect.Root
      value={radixValue}
      onValueChange={(next) => onValueChange(next === EMPTY_SENTINEL ? '' : next)}
      disabled={disabled}
    >
      <RadixSelect.Trigger
        id={id}
        aria-label={ariaLabel}
        className={`rf-select-trigger group inline-flex min-w-0 max-w-full cursor-pointer items-center justify-between gap-2 border border-[var(--border)] bg-[var(--surface-2)] text-left text-[var(--text)] transition-colors hover:border-[var(--border-strong)] focus-visible:border-[var(--accent)] focus-visible:shadow-[0_0_0_3px_var(--accent-ring)] focus-visible:outline-none disabled:cursor-not-allowed disabled:opacity-50 data-[placeholder]:text-[var(--text-muted)] ${SIZE_CLASSES[size]} ${className}`}
      >
        <span className="truncate">
          <RadixSelect.Value placeholder={placeholder} />
        </span>
        <RadixSelect.Icon asChild>
          <ChevronDown className="size-4 shrink-0 text-[var(--text-muted)] transition-transform duration-150 group-data-[state=open]:rotate-180" />
        </RadixSelect.Icon>
      </RadixSelect.Trigger>

      <RadixSelect.Portal>
        <RadixSelect.Content
          position="popper"
          sideOffset={4}
          className={`rf-select-content z-[90] max-h-[280px] min-w-[var(--radix-select-trigger-width)] overflow-hidden rounded-xl border border-[var(--border-strong)] bg-[var(--surface)] p-1 text-[var(--text)] shadow-[var(--shadow-lg)] ${contentClassName}`}
        >
          <RadixSelect.ScrollUpButton className="flex h-6 cursor-default items-center justify-center bg-[var(--surface)] text-[var(--text-muted)]">
            <ChevronUp className="h-3.5 w-3.5" />
          </RadixSelect.ScrollUpButton>
          <RadixSelect.Viewport className="p-0.5">
            {effectiveOptions.map((opt) => {
              const itemValue = opt.value === '' ? EMPTY_SENTINEL : opt.value;
              return (
                <RadixSelect.Item
                  key={itemValue}
                  value={itemValue}
                  disabled={opt.disabled}
                  className="relative flex min-h-[var(--control-sm)] cursor-pointer select-none items-center justify-between gap-3 rounded-lg py-2 pl-3 pr-8 text-sm text-[var(--text-secondary)] outline-none transition-colors data-[disabled]:pointer-events-none data-[highlighted]:bg-[var(--surface-hover)] data-[state=checked]:font-medium data-[highlighted]:text-[var(--text)] data-[state=checked]:text-[var(--text)] data-[disabled]:opacity-45"
                >
                  <div className="min-w-0">
                    <RadixSelect.ItemText>{opt.label}</RadixSelect.ItemText>
                    {opt.description && (
                      <div className="truncate text-xs text-[var(--text-muted)]">
                        {opt.description}
                      </div>
                    )}
                  </div>
                  <RadixSelect.ItemIndicator className="absolute right-2 inline-flex items-center justify-center">
                    <Check className="h-3.5 w-3.5 text-[var(--accent)]" />
                  </RadixSelect.ItemIndicator>
                </RadixSelect.Item>
              );
            })}
          </RadixSelect.Viewport>
          <RadixSelect.ScrollDownButton className="flex h-6 cursor-default items-center justify-center bg-[var(--surface)] text-[var(--text-muted)]">
            <ChevronDown className="h-3.5 w-3.5" />
          </RadixSelect.ScrollDownButton>
        </RadixSelect.Content>
      </RadixSelect.Portal>
    </RadixSelect.Root>
  );
}
