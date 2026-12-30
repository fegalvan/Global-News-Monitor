import type { Bucket, Coverage, Filters, Freshness, History, Sample, Window } from './api'

const HOUR = 3_600_000
const DAY = 24 * HOUR
const dateTime = new Intl.DateTimeFormat('en-GB', {
  day: '2-digit', month: 'short', year: 'numeric', hour: '2-digit', minute: '2-digit',
  hourCycle: 'h23', timeZone: 'UTC',
})
const numberFormat = new Intl.NumberFormat('en-US')

export const categories = ['conflict', 'crisis', 'cyber', 'diplomacy', 'economics', 'politics', 'protest']
export const categoryColors: Record<string, string> = {
  conflict: '#e06c65', crisis: '#e5a94c', cyber: '#a78bfa', diplomacy: '#48c0d8',
  economics: '#60a5fa', politics: '#b98ecf', protest: '#9fc26b',
}
export function categoryLabel(category: string) {
  if (category === 'diplomacy') return 'Statements & diplomacy'
  if (category === 'conflict') return 'Conflict & military'
  return category.charAt(0).toUpperCase() + category.slice(1)
}

export const precisionLabels = {
  country: 'Country level', administrative_area: 'Region or state', locality: 'Locality',
  unknown: 'Precision unavailable', none: 'No location in record',
}
export const count = (value: number) => numberFormat.format(value)
export const utc = (iso: string | null) => iso ? `${dateTime.format(new Date(iso))} UTC` : '—'

export function coverageTotals(coverage: Coverage[]) {
  return coverage.reduce((sum, row) => ({
    expected: sum.expected + row.expected_exports,
    completed: sum.completed + row.completed_exports,
    expired: sum.expired + (row.expired_exports ?? 0),
  }), { expected: 0, completed: 0, expired: 0 })
}

export function periodLink(period: Window, filters: Filters, section: 'coverage' | 'indicators' | 'share-title' = 'coverage') {
  const params = new URLSearchParams({
    start: new Date(period.start).toISOString(), end: new Date(period.end).toISOString(),
  })
  if (filters.country) params.set('country', filters.country)
  if (filters.category) params.set('category', filters.category)
  return `?${params}#${section}`
}

export function latestComparableDay(days: History['daily']) {
  for (let i = days.length - 1; i > 0; i--) {
    if (days[i].count !== null && days[i - 1].count !== null
      && Date.parse(days[i - 1].end) === Date.parse(days[i].start)) return days[i]
  }
  return null
}

const freshnessLabels = {
  healthy: 'Updates arriving',
  source_stale: 'Source updates delayed',
  ingestion_stale: 'Dashboard updates delayed',
  no_successful_ingest: 'Waiting for the first update',
  unavailable: 'Update status unavailable',
  checking: 'Checking data',
}

export function freshnessStatus(status: Freshness['status'] | undefined, error: boolean) {
  const tone = error ? 'unavailable' : status ?? 'checking'
  return { tone, label: freshnessLabels[tone] }
}

export function liveWindow(days: number, sourceExport: string | null, now = Date.now()): Window {
  // The upstream export clock can be slightly ahead of this browser.
  const end = Math.max(now, sourceExport ? Date.parse(sourceExport) + 1 : now)
  return { start: new Date(end - days * DAY).toISOString(), end: new Date(end).toISOString() }
}

function validWindow(start: number, end: number): Window | null {
  if (!Number.isFinite(start) || !Number.isFinite(end) || start < 0 || end <= start || end - start > 30 * DAY) {
    return null
  }
  return { start: new Date(start).toISOString(), end: new Date(end).toISOString() }
}

export function customWindow(startInput: string, endInput: string): Window | null {
  return validWindow(Date.parse(`${startInput}Z`), Date.parse(`${endInput}Z`))
}

export function readSelection(params: URLSearchParams) {
  const country = params.get('country')?.toUpperCase() ?? ''
  const category = params.get('category') ?? ''
  const start = params.get('start') ?? ''
  const end = params.get('end') ?? ''
  const custom = start.endsWith('Z') && end.endsWith('Z') ? validWindow(Date.parse(start), Date.parse(end)) : null
  const mode = custom ? 'custom' : params.get('days') === '7' ? '7' : '1'
  return {
    country: /^[A-Z]{2,3}$/.test(country) ? country : '', category: categories.includes(category) ? category : '',
    custom, mode,
  } as const
}

export function isWeekly(window: Window) {
  return Date.parse(window.end) - Date.parse(window.start) === 7 * DAY
}

export function percentage(value: number, total: number, digits = 2) {
  if (!total) return '—'
  const unit = 10 ** -digits
  const share = 100 * value / total
  if (value > 0 && share < unit) return '<' + unit.toFixed(digits) + '%'
  if (value < total && share.toFixed(digits) === (100).toFixed(digits)) return '>' + (100 - unit).toFixed(digits) + '%'
  return share.toFixed(digits) + '%'
}

export function signedPercent(change: number) {
  if (change && Math.abs(change) < .1) return change < 0 ? '−<0.1%' : '+<0.1%'
  return new Intl.NumberFormat(undefined, { signDisplay: 'exceptZero', maximumFractionDigits: 1 }).format(change) + '%'
}

export function activitySeries(rows: Sample[], window: Window, bucket: Bucket, coverage: Coverage[], checkedAt = Date.now()) {
  const size = bucket === 'hour' ? HOUR : DAY
  const start = Date.parse(window.start)
  const first = Math.floor(start / size) * size
  const end = Date.parse(window.end)
  const counts = new Map(rows.map((row) => [Date.parse(row.bucket_start), row.count]))
  const observed = new Set(coverage.filter(
    (row) => row.expected_exports === size / (15 * 60_000) && row.completed_exports === row.expected_exports,
  ).map((row) => Date.parse(row.bucket_start)))
  const series = []
  const safeNow = Number.isFinite(checkedAt) ? checkedAt : Date.now()
  for (let time = first; time < end; time += size) {
    const complete = time >= start && time + size <= Math.min(end, safeNow) && observed.has(time)
    series.push({ time, count: complete ? counts.get(time) ?? 0 : null })
  }
  return series
}

export function sourceLink(value: string | null, domain?: string) {
  const trimmed = value?.trim()
  if (!trimmed || !/^https?:\/\//i.test(trimmed) || /[\s\\\u0000-\u001f\u007f]/.test(trimmed)) return null
  try {
    const url = new URL(trimmed)
    const hostname = url.hostname.toLowerCase()
    const publicStyleHost = /^[a-z0-9][a-z0-9.-]*\.[a-z][a-z0-9-]*$/i.test(hostname)
      && !/\.(localhost|local|internal|test|invalid|example)$/.test(hostname)
    return publicStyleHost && !url.username && !url.password && (!domain || hostname === domain)
      && (!url.port || url.port === '80' || url.port === '443')
      && (url.protocol === 'https:' || url.protocol === 'http:') ? url.href : null
  } catch {
    return null
  }
}
