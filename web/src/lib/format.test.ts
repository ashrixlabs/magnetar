import { describe, expect, it } from 'vitest'
import {
  formatBytes,
  formatCommittedTime,
  formatDuration,
  formatRelativeTime,
  formatShortId,
  formatShortObjectKey,
  formatTimeShort,
} from './format'

describe('formatBytes', () => {
  it('formats zero and sub-KB values', () => {
    expect(formatBytes(0)).toBe('0 B')
    expect(formatBytes(-10)).toBe('0 B')
    expect(formatBytes(512)).toBe('512 B')
  })

  it('formats KB, MB, GB, and TB values', () => {
    expect(formatBytes(120 * 1024)).toBe('120 KB')
    expect(formatBytes(42 * 1024 * 1024)).toBe('42 MB')
    expect(formatBytes(3.2 * 1024 * 1024 * 1024)).toBe('3.2 GB')
    expect(formatBytes(124 * 1024 * 1024 * 1024)).toBe('124 GB')
    expect(formatBytes(2 * 1024 * 1024 * 1024 * 1024)).toBe('2 TB')
  })
})

describe('formatDuration', () => {
  it('formats seconds, minutes, hours, and days', () => {
    expect(formatDuration(40)).toBe('40s')
    expect(formatDuration(720)).toBe('12m')
    expect(formatDuration(3 * 3600)).toBe('3h')
    expect(formatDuration(2 * 86400)).toBe('2d')
    expect(formatDuration(-5)).toBe('0s')
  })
})

describe('formatRelativeTime', () => {
  it('formats timestamps relative to a reference date', () => {
    const now = new Date('2026-11-28T10:42:00Z')
    expect(formatRelativeTime('2026-11-28T10:41:52Z', now)).toBe('8s ago')
    expect(formatRelativeTime('2026-11-28T10:40:00Z', now)).toBe('2m ago')
    expect(formatRelativeTime('2026-11-28T07:42:00Z', now)).toBe('3h ago')
    expect(formatRelativeTime('2026-11-26T10:42:00Z', now)).toBe('2d ago')
  })

  it('handles invalid timestamps gracefully', () => {
    expect(formatRelativeTime('not-a-date')).toBe('—')
  })
})

describe('formatShortId and formatShortObjectKey', () => {
  it('shows first 4 and last 2 chars for long IDs and digests', () => {
    expect(
      formatShortId(
        '9f3a84b7d21c08f45e1a9d3b7c210e58a4d2c7f1983e104ab729c0e44f81d3c1'
      )
    ).toBe('9f3a...c1')
    expect(formatShortId('cred_7f3a91c8d4e2108a')).toBe('cred...8a')
    expect(formatShortId('short')).toBe('short')
  })

  it('shortens the trailing digest of object keys', () => {
    expect(
      formatShortObjectKey(
        'objects/sha256/9f/3a/9f3a84b7d21c08f45e1a9d3b7c210e58a4d2c7f1983e104ab729c0e44f81d3c1'
      )
    ).toBe('objects/sha256/9f/3a/9f3a...c1')
  })
})

describe('formatTimeShort and formatCommittedTime', () => {
  it('formats HH:MM and relative day labels', () => {
    const now = new Date(2026, 10, 28, 12, 0, 0)
    const today = new Date(2026, 10, 28, 10, 42, 0)
    const yesterday = new Date(2026, 10, 27, 16, 0, 0)
    const older = new Date(2026, 10, 24, 9, 15, 0)

    expect(formatTimeShort(today)).toBe('10:42')
    expect(formatCommittedTime(today, now)).toBe('10:42')
    expect(formatCommittedTime(today, now, true)).toBe('Today 10:42')
    expect(formatCommittedTime(yesterday, now)).toBe('Yesterday')
    expect(formatCommittedTime(older, now)).toBe('Nov 24')

    expect(formatDuration(2 * 86400, 'fr')).toBe('2j')
    expect(formatRelativeTime('2026-11-28T10:41:52Z', new Date('2026-11-28T10:42:00Z'), 'fr')).toBe('il y a 8s')
    expect(formatCommittedTime(today, now, true, 'fr')).toBe("Aujourd'hui 10:42")
    expect(formatCommittedTime(yesterday, now, false, 'fr')).toBe('Hier')
  })
})
