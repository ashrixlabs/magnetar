import { type Language } from './i18n'

const KB = 1024
const MB = KB * 1024
const GB = MB * 1024
const TB = GB * 1024

/**
 * Formats a byte count into human-readable B / KB / MB / GB / TB units (binary 1024 base).
 */
export function formatBytes(bytes: number): string {
  if (!Number.isFinite(bytes) || bytes <= 0) return '0 B'
  if (bytes < KB) return `${Math.round(bytes)} B`
  if (bytes < MB) {
    const val = bytes / KB
    return `${val < 10 && val % 1 !== 0 ? val.toFixed(1) : Math.round(val)} KB`
  }
  if (bytes < GB) {
    const val = bytes / MB
    return `${val < 10 && val % 1 !== 0 ? val.toFixed(1) : Math.round(val)} MB`
  }
  if (bytes < TB) {
    const val = bytes / GB
    const formatted = Number.isInteger(val)
      ? String(val)
      : val.toFixed(1).replace(/\.0$/, '')
    return `${formatted} GB`
  }
  const val = bytes / TB
  const formatted = Number.isInteger(val)
    ? String(val)
    : val.toFixed(1).replace(/\.0$/, '')
  return `${formatted} TB`
}

/**
 * Formats a duration in seconds into compact units like "40s", "12m", "3h", "2d".
 */
export function formatDuration(seconds: number, lang: Language = 'en'): string {
  if (!Number.isFinite(seconds) || seconds < 0) return '0s'
  const whole = Math.floor(seconds)
  if (whole < 60) return `${whole}s`
  if (whole < 3600) return `${Math.floor(whole / 60)}m`
  if (whole < 86400) return `${Math.floor(whole / 3600)}h`
  const dayUnit = lang === 'fr' ? 'j' : 'd'
  return `${Math.floor(whole / 86400)}${dayUnit}`
}

/**
 * Formats an ISO timestamp or Date as a relative time string ("8s ago" / "il y a 8s").
 */
export function formatRelativeTime(
  input: string | Date,
  now: Date = new Date(),
  lang: Language = 'en'
): string {
  const date = typeof input === 'string' ? new Date(input) : input
  const time = date.getTime()
  if (Number.isNaN(time)) return '—'
  const diffSeconds = Math.max(0, Math.floor((now.getTime() - time) / 1000))
  const dur = formatDuration(diffSeconds, lang)
  return lang === 'fr' ? `il y a ${dur}` : `${dur} ago`
}

/**
 * Formats an ID or hex digest using the first 4 and last 2 characters (e.g. "9f3a...c1").
 */
export function formatShortId(value: string): string {
  if (!value) return ''
  if (value.length <= 8) return value
  return `${value.slice(0, 4)}...${value.slice(-2)}`
}

/**
 * Formats an object key like "objects/sha256/9f/3a/<64-char-hex>" by shortening the trailing digest.
 */
export function formatShortObjectKey(objectKey: string): string {
  const idx = objectKey.lastIndexOf('/')
  if (idx === -1) return formatShortId(objectKey)
  const prefix = objectKey.slice(0, idx + 1)
  const tail = objectKey.slice(idx + 1)
  return `${prefix}${formatShortId(tail)}`
}

/**
 * Formats a timestamp as HH:MM (24-hour).
 */
export function formatTimeShort(input: string | Date): string {
  const date = typeof input === 'string' ? new Date(input) : input
  if (Number.isNaN(date.getTime())) return '—'
  const hh = String(date.getHours()).padStart(2, '0')
  const mm = String(date.getMinutes()).padStart(2, '0')
  return `${hh}:${mm}`
}

/**
 * Formats a committed timestamp as "10:42" (today), "Yesterday"/"Hier", or "Nov 24"/"24 nov.".
 */
export function formatCommittedTime(
  input: string | Date,
  now: Date = new Date(),
  includeTodayPrefix = false,
  lang: Language = 'en'
): string {
  const date = typeof input === 'string' ? new Date(input) : input
  if (Number.isNaN(date.getTime())) return '—'

  const startOfToday = new Date(
    now.getFullYear(),
    now.getMonth(),
    now.getDate()
  )
  const startOfDate = new Date(
    date.getFullYear(),
    date.getMonth(),
    date.getDate()
  )
  const diffDays = Math.round(
    (startOfToday.getTime() - startOfDate.getTime()) / 86_400_000
  )

  if (diffDays === 0) {
    const time = formatTimeShort(date)
    if (!includeTodayPrefix) return time
    return lang === 'fr' ? `Aujourd'hui ${time}` : `Today ${time}`
  }
  if (diffDays === 1) {
    return lang === 'fr' ? 'Hier' : 'Yesterday'
  }
  return date.toLocaleDateString(lang === 'fr' ? 'fr-FR' : 'en-US', {
    month: 'short',
    day: 'numeric',
  })
}
