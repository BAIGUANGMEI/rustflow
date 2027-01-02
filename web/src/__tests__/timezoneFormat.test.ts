import { beforeEach, describe, expect, it } from 'vitest';
import {
  classifyRunPhase,
  formatChartTick,
  formatClock,
  formatDateShort,
  formatIsoShort,
  formatIsoWithOffset,
  formatRelTime,
  formatTimestampOrBuiltin,
  getRunPrimaryTime,
  RUN_FILTER_STATES,
  stateMeta,
} from '../lib/format';

it('localizes every run state while preserving colors and unknown wire values', () => {
  for (const state of RUN_FILTER_STATES.filter(Boolean)) {
    expect(stateMeta(state, 'zh').label).not.toBe(stateMeta(state).label);
    expect(stateMeta(state, 'zh').color).toBe(stateMeta(state).color);
  }
  expect(stateMeta('failed', 'zh').label).toBe('失败');
  expect(stateMeta('future_state', 'zh').label).toBe('future_state');
});
import {
  buildTimeZoneOptions,
  getActiveTimeZone,
  getTimeZoneOffsetLabel,
  isValidTimeZone,
  loadStoredTimeZone,
  LOCAL_TIMEZONE,
  resolveTimeZone,
  saveStoredTimeZone,
  setActiveTimeZone,
  TIMEZONE_STORAGE_KEY,
} from '../lib/timezone';
import type { StateType } from '../types/api';

describe('timezone helpers and formatters', () => {
  beforeEach(() => {
    localStorage.clear();
    setActiveTimeZone('UTC');
  });

  it('validates, resolves, stores, and falls back gracefully on invalid timezones', () => {
    expect(isValidTimeZone(LOCAL_TIMEZONE)).toBe(true);
    expect(isValidTimeZone('Asia/Shanghai')).toBe(true);
    expect(isValidTimeZone('Invalid/Zone')).toBe(false);
    expect(isValidTimeZone('')).toBe(false);

    const browserFallback = resolveTimeZone('Invalid/Zone');
    expect(browserFallback).toBe(resolveTimeZone(LOCAL_TIMEZONE));

    saveStoredTimeZone('Asia/Shanghai');
    expect(localStorage.getItem(TIMEZONE_STORAGE_KEY)).toBe('Asia/Shanghai');
    expect(loadStoredTimeZone()).toBe('Asia/Shanghai');

    saveStoredTimeZone('Not/A_Zone');
    expect(loadStoredTimeZone()).toBe(LOCAL_TIMEZONE);

    setActiveTimeZone('America/New_York');
    expect(getActiveTimeZone()).toBe('America/New_York');
  });

  it('formats offset labels and builds options including custom valid zones', () => {
    const winter = new Date('2025-12-15T12:00:00.000Z');
    expect(getTimeZoneOffsetLabel('UTC', winter)).toBe('UTC');
    expect(getTimeZoneOffsetLabel('Asia/Shanghai', winter)).toBe('UTC+8');
    expect(getTimeZoneOffsetLabel('America/New_York', winter)).toBe('UTC-5');
    expect(getTimeZoneOffsetLabel('Asia/Kolkata', winter)).toBe('UTC+5:30');

    const opts = buildTimeZoneOptions('Pacific/Auckland', 'zh', winter);
    expect(opts.some((o) => o.value === LOCAL_TIMEZONE && o.label === '跟随系统')).toBe(true);
    expect(opts.some((o) => o.value === 'Asia/Shanghai' && o.description === 'UTC+8')).toBe(true);
    expect(opts.some((o) => o.value === 'Pacific/Auckland')).toBe(true);
  });

  it('formats timestamps accurately across UTC, Asia/Shanghai, and America/New_York', () => {
    const iso = '2025-12-31T23:45:12.345Z';
    const ts = Date.parse(iso);

    expect(formatIsoShort(iso, 'UTC')).toBe('2025-12-31 23:45:12');
    expect(formatIsoShort(iso, 'Asia/Shanghai')).toBe('2026-01-01 07:45:12');
    expect(formatIsoShort(iso, 'America/New_York')).toBe('2025-12-31 18:45:12');

    expect(formatDateShort(iso, 'UTC')).toBe('12-31 23:45:12');
    expect(formatDateShort(iso, 'Asia/Shanghai')).toBe('01-01 07:45:12');
    expect(formatDateShort(iso, 'America/New_York')).toBe('12-31 18:45:12');

    expect(formatClock(iso, 'UTC')).toBe('23:45:12.345');
    expect(formatClock(iso, 'Asia/Shanghai')).toBe('07:45:12.345');
    expect(formatClock(iso, 'America/New_York')).toBe('18:45:12.345');

    expect(formatChartTick(ts, '24h', 'UTC')).toBe('23:45');
    expect(formatChartTick(ts, '24h', 'Asia/Shanghai')).toBe('07:45');
    expect(formatChartTick(ts, '7d', 'Asia/Shanghai')).toBe('01-01');
    expect(formatChartTick(ts, 'all', 'America/New_York')).toBe('12-31');

    // Midnight formatting must never emit hour 24
    expect(formatClock('2025-12-31T16:00:05.007Z', 'Asia/Shanghai')).toBe('00:00:05.007');

    // Active global timezone fallback and invalid timezone fallback
    setActiveTimeZone('Asia/Shanghai');
    expect(formatIsoShort(iso)).toBe('2026-01-01 07:45:12');
    expect(formatIsoShort(iso, 'Bad/TZ')).toBe(formatIsoShort(iso, LOCAL_TIMEZONE));

    expect(formatTimestampOrBuiltin('1970-01-01T00:00:00Z', 'Built-in', 'Asia/Shanghai')).toBe('Built-in');
    expect(formatTimestampOrBuiltin(iso, 'Built-in', 'Asia/Shanghai')).toBe('2026-01-01 07:45:12');
  });

  it('formats relative future and past timestamps against explicit nowMs', () => {
    const now = Date.parse('2025-12-31T12:00:00.000Z');
    expect(formatRelTime('2025-12-31T12:15:00.000Z', 'en', now)).toBe('in 15m');
    expect(formatRelTime('2025-12-31T12:15:00.000Z', 'zh', now)).toBe('15分钟后');
    expect(formatRelTime('2025-12-31T11:58:00.000Z', 'en', now)).toBe('2m ago');
    expect(formatRelTime('2025-12-31T11:58:00.000Z', 'zh', now)).toBe('2分钟前');
  });

  it('classifies all 11 StateType values into active, upcoming, or past', () => {
    const expected: Record<StateType, 'active' | 'upcoming' | 'past'> = {
      running: 'active',
      cancelling: 'active',
      scheduled: 'upcoming',
      pending: 'upcoming',
      paused: 'upcoming',
      awaiting_retry: 'upcoming',
      awaiting_concurrency_slot: 'upcoming',
      completed: 'past',
      failed: 'past',
      crashed: 'past',
      cancelled: 'past',
    };

    (Object.keys(expected) as StateType[]).forEach((state) => {
      expect(classifyRunPhase(state)).toBe(expected[state]);
    });
  });

  it('shows when a paused execution started even if it has a schedule', () => {
    const iso = '2025-01-01T12:01:00Z';
    expect(getRunPrimaryTime({
      state_type: 'paused', start_time: iso, scheduled_start_time: '2025-01-01T12:00:00Z',
    })).toEqual({ kind: 'started', iso });
  });

  it('selects canonical primary timestamps per run phase', () => {
    expect(
      getRunPrimaryTime({
        state_type: 'scheduled',
        scheduled_start_time: '2026-01-01T00:00:00Z',
        created_at: '2025-12-31T00:00:00Z',
      })
    ).toEqual({ kind: 'scheduled', iso: '2026-01-01T00:00:00Z' });

    expect(
      getRunPrimaryTime({
        state_type: 'pending',
        scheduled_start_time: null,
        created_at: '2025-12-31T00:00:00Z',
      })
    ).toEqual({ kind: 'created', iso: '2025-12-31T00:00:00Z' });

    expect(
      getRunPrimaryTime({
        state_type: 'running',
        scheduled_start_time: '2025-12-31T01:00:00Z',
        start_time: '2025-12-31T01:00:05Z',
        created_at: '2025-12-31T00:00:00Z',
      })
    ).toEqual({ kind: 'started', iso: '2025-12-31T01:00:05Z' });

    expect(
      getRunPrimaryTime({
        state_type: 'completed',
        start_time: '2025-12-31T01:00:05Z',
        end_time: '2025-12-31T01:02:05Z',
        created_at: '2025-12-31T00:00:00Z',
      })
    ).toEqual({ kind: 'ended', iso: '2025-12-31T01:02:05Z' });

    expect(
      getRunPrimaryTime({
        state_type: 'cancelled',
        start_time: null,
        end_time: null,
        created_at: '2025-12-31T00:00:00Z',
      })
    ).toEqual({ kind: 'created', iso: '2025-12-31T00:00:00Z' });
  });

  it('formatIsoWithOffset uses DST offset at timestamp instant and filter includes all non-obvious states', () => {
    expect(formatIsoWithOffset('2025-07-15T12:00:00.000Z', 'America/New_York')).toBe(
      '2025-07-15 08:00:00 UTC-4'
    );
    expect(formatIsoWithOffset('2025-12-15T12:00:00.000Z', 'America/New_York')).toBe(
      '2025-12-15 07:00:00 UTC-5'
    );
    expect(RUN_FILTER_STATES).toContain('cancelling');
    expect(RUN_FILTER_STATES).toContain('paused');
    expect(RUN_FILTER_STATES).toContain('awaiting_concurrency_slot');
  });
});
