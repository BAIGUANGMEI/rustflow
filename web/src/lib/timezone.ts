export const LOCAL_TIMEZONE = 'local';
export const TIMEZONE_STORAGE_KEY = 'rf_timezone';

export const TIMEZONE_PRESETS = [
  LOCAL_TIMEZONE,
  'UTC',
  'Asia/Shanghai',
  'Asia/Tokyo',
  'Asia/Singapore',
  'Asia/Kolkata',
  'Europe/London',
  'Europe/Berlin',
  'America/New_York',
  'America/Chicago',
  'America/Denver',
  'America/Los_Angeles',
  'Australia/Sydney',
] as const;

export interface TimeZoneOption {
  value: string;
  label: string;
  description?: string;
}

const offsetFormatterCache = new Map<string, Intl.DateTimeFormat>();

let activeTimeZonePref = LOCAL_TIMEZONE;

export function isValidTimeZone(tz: string | null | undefined): tz is string {
  if (!tz || typeof tz !== 'string') return false;
  if (tz === LOCAL_TIMEZONE) return true;
  try {
    new Intl.DateTimeFormat('en-US', { timeZone: tz });
    return true;
  } catch {
    return false;
  }
}

export function detectBrowserTimeZone(): string {
  try {
    const detected = Intl.DateTimeFormat().resolvedOptions().timeZone;
    if (detected && detected !== LOCAL_TIMEZONE && isValidTimeZone(detected)) {
      return detected;
    }
  } catch {
    // ignore
  }
  return 'UTC';
}

export function resolveTimeZone(pref?: string | null): string {
  if (!pref || pref === LOCAL_TIMEZONE) return detectBrowserTimeZone();
  if (isValidTimeZone(pref)) return pref;
  return detectBrowserTimeZone();
}

export function getTimeZoneOffsetLabel(tz?: string | null, date: Date = new Date()): string {
  const resolved = resolveTimeZone(tz ?? activeTimeZonePref);
  try {
    let fmt = offsetFormatterCache.get(resolved);
    if (!fmt) {
      fmt = new Intl.DateTimeFormat('en-US', {
        timeZone: resolved,
        timeZoneName: 'shortOffset',
      });
      offsetFormatterCache.set(resolved, fmt);
    }
    const raw = fmt.formatToParts(date).find((p) => p.type === 'timeZoneName')?.value ?? '';
    if (!raw || raw === 'GMT' || raw === 'UTC') return 'UTC';
    const match = /^(?:GMT|UTC)([+-])0?(\d+)(?::(\d{2}))?$/.exec(raw);
    if (match) {
      const sign = match[1];
      const hours = match[2];
      const mins = match[3];
      if (mins && mins !== '00') return `UTC${sign}${hours}:${mins}`;
      if (hours === '0') return 'UTC';
      return `UTC${sign}${hours}`;
    }
    return raw.replace(/^GMT/, 'UTC');
  } catch {
    return 'UTC';
  }
}

export function buildTimeZoneOptions(
  currentPref: string,
  lang: 'en' | 'zh' = 'en',
  now: Date = new Date()
): TimeZoneOption[] {
  const browserTz = detectBrowserTimeZone();
  const seen = new Set<string>();
  const list: string[] = [];

  for (const preset of TIMEZONE_PRESETS) {
    if (!seen.has(preset)) {
      seen.add(preset);
      list.push(preset);
    }
  }
  if (currentPref && currentPref !== LOCAL_TIMEZONE && isValidTimeZone(currentPref) && !seen.has(currentPref)) {
    seen.add(currentPref);
    list.push(currentPref);
  }

  return list.map((tz) => {
    if (tz === LOCAL_TIMEZONE) {
      return {
        value: LOCAL_TIMEZONE,
        label: lang === 'zh' ? '跟随系统' : 'Local',
        description: `${browserTz} · ${getTimeZoneOffsetLabel(browserTz, now)}`,
      };
    }
    const offset = getTimeZoneOffsetLabel(tz, now);
    return {
      value: tz,
      label: tz,
      description: offset,
    };
  });
}

export function loadStoredTimeZone(): string {
  try {
    const saved = localStorage.getItem(TIMEZONE_STORAGE_KEY);
    if (isValidTimeZone(saved)) return saved;
  } catch {
    // ignore
  }
  return LOCAL_TIMEZONE;
}

export function saveStoredTimeZone(tz: string): void {
  const normalized = isValidTimeZone(tz) ? tz : LOCAL_TIMEZONE;
  try {
    localStorage.setItem(TIMEZONE_STORAGE_KEY, normalized);
  } catch {
    // ignore
  }
}

export function setActiveTimeZone(tz: string): void {
  activeTimeZonePref = isValidTimeZone(tz) ? tz : LOCAL_TIMEZONE;
}

export function getActiveTimeZone(): string {
  return resolveTimeZone(activeTimeZonePref);
}
