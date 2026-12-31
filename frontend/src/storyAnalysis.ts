import type { SourceCoverage } from './api'

type Article = SourceCoverage['articles'][number]

export type StoryGroup = {
  members: Article[]
  hostCount: number
  earliestRecordTime: string
  latestRecordTime: string
}

export type BoilerplateReason = 'single_host_cross_category' | 'single_host_directory_template'

export type BoilerplateTemplate = {
  key: string
  host: string
  title: string
  reason: BoilerplateReason
  urlCount: number
  categories: string[]
  recordCount: number
  earliestRecordTime: string
  latestRecordTime: string
  members: Article[]
}

export type SingleHostRepeat = {
  key: string
  host: string
  title: string
  urlCount: number
  recordCount: number
  members: Article[]
}

export type StoryPoint = {
  article: Article
  url: string
  host: string
  time: string
  millis: number
  offsetMinutes: number
  cumulativeHosts: number
  cumulativeUrls: number
  cumulativeRecords: number
  isNewHost: boolean
}

export type StoryEvidence = StoryGroup & {
  id: string
  title: string
  urlCount: number
  recordCount: number
  recordsPerUrl: number | null
  spanMinutes: number
  initialHosts: number
  hostsAddedAfterStart: number
  hosts: string[]
  categories: string[]
  timeline: StoryPoint[]
  growthLabel: string
}

export type SampleDiversity = {
  urlCount: number
  hostCount: number
  recordCount: number
  recordsPerUrl: number | null
  effectiveHosts: number | null
}

export type StoryAnalysis = {
  groups: StoryEvidence[]
  excludedTemplates: BoilerplateTemplate[]
  singleHostRepeats: SingleHostRepeat[]
  boilerplateUrlCount: number
  boilerplateHosts: string[]
  pool: SampleDiversity
}

// The briefing endpoint returns at most 240 titled URLs. The v1.3 follow-up compared three adjacent 15-minute exports.
export const SAMPLE_LIMIT = 240
export const MAX_STORY_SPAN_MS = 30 * 60_000
const MIN_EFFECTIVE_SAMPLE = 20

function recordTime(value: string) {
  // Require a zone and reject calendar overflows that Date.parse silently rolls forward.
  if (!/^\d{4}-\d\d-\d\dT(?:[01]\d|2[0-3]):\d\d:\d\d(?:\.\d{1,6})?(?:Z|[+-]\d\d:\d\d)$/.test(value)) return NaN
  const date = value.slice(0, 10)
  const midnight = Date.parse(date)
  if (!Number.isFinite(midnight) || new Date(midnight).toISOString().slice(0, 10) !== date) return NaN
  return Date.parse(value)
}

function normalizeHost(domain: string) {
  return domain.toLowerCase().replace(/^www\./, '')
}

function safeRecordCount(value: unknown): number | null {
  return typeof value === 'number' && Number.isFinite(value) && value >= 0 ? Math.floor(value) : null
}

function sumRecords(articles: readonly Article[]): { total: number; hasValues: boolean } {
  let total = 0
  let hasValues = false
  for (const article of articles) {
    const count = safeRecordCount(article.record_count)
    if (count !== null) {
      hasValues = true
      total += count
    }
  }
  return { total, hasValues }
}

// The API orders records newest first. Keep microseconds from PostgreSQL
// because Date.parse alone would treat nearby instants as a tie.
function recordBatches(articles: readonly Article[]) {
  const batches: { time: string; members: Article[] }[] = []
  for (const article of articles.slice(0, SAMPLE_LIMIT)) {
    const value = article.latest_record_time
    const millis = recordTime(value)
    if (!Number.isFinite(millis)) continue
    const extra = value.match(/\.\d{3}(\d+)/)?.[1].replace(/0+$/, '') ?? ''
    const time = new Date(millis).toISOString().replace('Z', extra + 'Z')
    const last = batches.at(-1)
    if (last?.time === time) last.members.push(article)
    else batches.push({ time, members: [article] })
  }
  return batches
}

export function latestHeadlines(articles: readonly Article[]) {
  return recordBatches(articles).flatMap(({ members }) => {
    const seen = new Map<string, number>()
    const rounds: Article[][] = []
    for (const article of members) {
      const host = normalizeHost(article.domain)
      const round = seen.get(host) ?? 0
      seen.set(host, round + 1)
      ;(rounds[round] ??= []).push(article)
    }
    return rounds.flat()
  })
}

const generic = new Set([
  'a', 'an', 'the', 'and', 'of', 'on', 'to', 'in', 'for', 'from', 'with', 'at', 'by',
  'news', 'breaking', 'latest', 'headlines', 'world', 'local', 'today', 'live', 'updates',
  'sports', 'weather', 'traffic', 'business', 'politics', 'videos', 'top', 'stories',
])

// Generic directory / station-banner descriptors used ONLY for single-host repetition boilerplate detection.
const sectionDescriptors = new Set([
  'news', 'weather', 'traffic', 'sports', 'updates', 'headlines', 'videos', 'live',
  'local', 'breaking', 'today', 'latest', 'politics', 'business',
])

function sectionWordCount(key: string) {
  const seen = new Set<string>()
  for (const word of key.split(' ')) {
    if (sectionDescriptors.has(word)) seen.add(word)
  }
  return seen.size
}

function headlineKey(title: string, host: string) {
  // Remove publisher labels only where the words spell a hostname component.
  const labels = host.split('.')
  const publisher = labels.length === 2 ? labels[0].replaceAll('-', '') : null
  let text = title.normalize('NFKC').trim().toLowerCase()
    .replace(/^(?:breaking(?: news)?|update|video)\s*:\s*/, '')
  // Keep inner separators. A spaced minus before a number can change the claim.
  const parts = text.split(/(\s+[-–—|]\s+)/)
  const isPublisher = (part: string) => {
    const name = part.replace(/[\s-]/g, '')
    return name.length >= 3 && name === publisher && !generic.has(name) && name !== 'city'
  }
  if (parts.length > 1 && isPublisher(parts[0])) parts.splice(0, 2)
  if (parts.length > 1 && isPublisher(parts[parts.length - 1])) parts.splice(-2)
  text = parts.join('').replace(/\b(?:[a-z]\.){2,}/g, abbreviation => abbreviation.replaceAll('.', ''))
    .replace(/['’]/g, '')
    .replace(/(\p{N})\s*([:/])\s*(?=\p{N})/gu, '$1$2')

  // Keep order, negation, names and figures. Even a single changed word can
  // identify a different case in an otherwise identical court headline.
  const words = text.match(/\p{N}+(?:[-–:/]\p{N}+)+|[+−-]?\p{N}+(?:[.,]\p{N}+)*%?|[\p{L}\p{M}\p{N}]+|[?؟\p{Sc}<>≤≥≠=+−]|[-–—](?=\s*[\p{N}\p{Sc}])/gu) ?? []
  const specific = new Set(words.filter(word => !generic.has(word) && /\p{L}/u.test(word)))
  // For scripts without regular word boundaries, allow only a substantial
  // literal match. No translation or language inference from the source host.
  if (specific.size < 5) {
    const characters = text.match(/[\p{Script=Han}\p{Script=Hiragana}\p{Script=Katakana}\p{Script=Thai}]/gu) ?? []
    if (new Set(characters).size < 12) return null
  }
  return words.join(' ')
}

type Candidate = { article: Article; url: string; host: string; time: number; key: string; category: string }

function candidate(article: Article): Candidate | null {
  const { title, latest_record_time: timestamp } = article
  if (!title || title.length > 500 || !timestamp || timestamp.length > 32) return null
  if (!article.url || article.url.length > 4096 || !article.domain || article.domain.length > 253) return null
  const time = recordTime(timestamp)
  if (!Number.isFinite(time)) return null
  const url = article.url.trim()
  const hostname = /^https?:\/\/([a-z0-9][a-z0-9.-]*\.[a-z][a-z0-9-]*)(?::(?:80|443))?(?:[/?#]|$)/i.exec(url)?.[1]
  if (!hostname || hostname.toLowerCase() !== article.domain.toLowerCase() || /[\s\\]/.test(url)) return null
  const host = normalizeHost(hostname)
  const key = headlineKey(title, host)
  if (!key) return null
  const category = typeof article.category === 'string' ? article.category.trim().toLowerCase() : ''
  return { article, url, host, time, key, category }
}

function newestFirst(a: Candidate, b: Candidate) {
  return b.time - a.time || (a.url < b.url ? -1 : a.url > b.url ? 1 : 0)
}

function oldestFirst(a: Candidate, b: Candidate) {
  return a.time - b.time || (a.url < b.url ? -1 : a.url > b.url ? 1 : 0)
}

/**
 * Compute host diversity and records/URL ratio over unique trimmed URLs in the supplied slice.
 * Never mutates inputs; returns null for effectiveHosts when fewer than 20 unique URLs exist.
 */
export function sampleDiversity(articles: readonly Article[]): SampleDiversity {
  const urls = new Set<string>()
  const hosts = new Map<string, number>()
  let recordCount = 0
  let hasRecordValues = false

  for (const article of articles.slice(0, SAMPLE_LIMIT)) {
    const url = article.url?.trim()
    const host = article.domain ? normalizeHost(article.domain) : ''
    if (!url || !host || urls.has(url)) continue
    urls.add(url)
    hosts.set(host, (hosts.get(host) ?? 0) + 1)
    const count = safeRecordCount(article.record_count)
    if (count !== null) {
      hasRecordValues = true
      recordCount += count
    }
  }

  const urlCount = urls.size
  const hostCount = hosts.size
  let squares = 0
  for (const count of hosts.values()) squares += count * count
  return {
    urlCount,
    hostCount,
    recordCount,
    recordsPerUrl: urlCount > 0 && hasRecordValues ? recordCount / urlCount : null,
    effectiveHosts: urlCount >= MIN_EFFECTIVE_SAMPLE && squares > 0 ? (urlCount * urlCount) / squares : null,
  }
}

function boilerplateReason(hostItems: Candidate[]): BoilerplateReason | null {
  if (hostItems.length < 2) return null
  const categories = new Set(hostItems.map(item => item.category).filter(Boolean))
  if (categories.size >= 2) return 'single_host_cross_category'
  if (sectionWordCount(hostItems[0].key) >= 4) return 'single_host_directory_template'
  return null
}

function buildEvidence(itemsNewestFirst: Candidate[]): StoryEvidence {
  const chronological = itemsNewestFirst.slice().sort(oldestFirst)
  const earliest = chronological[0].time
  const latest = itemsNewestFirst[0].time
  const spanMinutes = Math.max(0, (latest - earliest) / 60_000)

  const seenHosts = new Set<string>()
  const hostOrder: string[] = []
  const categorySet = new Set<string>()
  let cumulativeRecords = 0
  let hasRecordValues = false
  let initialHosts = 0

  const timeline: StoryPoint[] = chronological.map((item, idx) => {
    const isNewHost = !seenHosts.has(item.host)
    if (isNewHost) {
      seenHosts.add(item.host)
      hostOrder.push(item.host)
      if (item.time === earliest) initialHosts += 1
    }
    if (item.category) categorySet.add(item.category)
    const count = safeRecordCount(item.article.record_count)
    if (count !== null) {
      hasRecordValues = true
      cumulativeRecords += count
    }
    return {
      article: item.article,
      url: item.url,
      host: item.host,
      time: new Date(item.time).toISOString(),
      millis: item.time,
      offsetMinutes: Math.max(0, (item.time - earliest) / 60_000),
      cumulativeHosts: seenHosts.size,
      cumulativeUrls: idx + 1,
      cumulativeRecords,
      isNewHost,
    }
  })

  const urlCount = itemsNewestFirst.length
  const hostCount = seenHosts.size
  const hostsAddedAfterStart = Math.max(0, hostCount - initialHosts)
  const growthLabel = spanMinutes === 0
    ? 'Same record time'
    : spanMinutes < 1
      ? '<1 min span'
      : `${Math.round(spanMinutes)} min span`

  return {
    id: itemsNewestFirst[0].url,
    title: itemsNewestFirst[0].article.title ?? '',
    members: itemsNewestFirst.map(item => item.article),
    hostCount,
    urlCount,
    recordCount: cumulativeRecords,
    recordsPerUrl: urlCount > 0 && hasRecordValues ? cumulativeRecords / urlCount : null,
    earliestRecordTime: new Date(earliest).toISOString(),
    latestRecordTime: new Date(latest).toISOString(),
    spanMinutes,
    initialHosts,
    hostsAddedAfterStart,
    hosts: hostOrder,
    categories: [...categorySet].sort(),
    timeline,
    growthLabel,
  }
}

/**
 * Analyze related headlines and single-host boilerplate templates within the first 240 supplied links.
 * Excluded templates are kept out of grouped evidence, never removed from original records.
 */
export function analyzeStories(articles: readonly Article[]): StoryAnalysis {
  const unique = new Map<string, Candidate>()
  const sliced = articles.slice(0, SAMPLE_LIMIT)
  for (const article of sliced) {
    const item = candidate(article)
    if (!item) continue
    const previous = unique.get(item.url)
    if (!previous || item.time > previous.time || (item.time === previous.time && item.key < previous.key)) {
      unique.set(item.url, item)
    }
  }

  // Group by (host, key) first to detect repetitive single-host templates before cross-site grouping.
  const byHostKey = new Map<string, Candidate[]>()
  const hostsByKey = new Map<string, Set<string>>()
  for (const item of unique.values()) {
    const hostKey = `${item.host}\0${item.key}`
    let list = byHostKey.get(hostKey)
    if (!list) {
      list = []
      byHostKey.set(hostKey, list)
    }
    list.push(item)
    let keyHosts = hostsByKey.get(item.key)
    if (!keyHosts) {
      keyHosts = new Set()
      hostsByKey.set(item.key, keyHosts)
    }
    keyHosts.add(item.host)
  }

  const excludedIds = new Set<string>()
  const excludedTemplates: BoilerplateTemplate[] = []
  const singleHostRepeats: SingleHostRepeat[] = []
  const boilerplateHostSet = new Set<string>()

  for (const hostItems of byHostKey.values()) {
    hostItems.sort(newestFirst)
    const reason = boilerplateReason(hostItems)
    const { host, key } = hostItems[0]
    if (reason) {
      boilerplateHostSet.add(host)
      for (const item of hostItems) excludedIds.add(item.url)
      const categories = [...new Set(hostItems.map(item => item.category).filter(Boolean))].sort()
      const { total } = sumRecords(hostItems.map(item => item.article))
      excludedTemplates.push({
        key,
        host,
        title: hostItems[0].article.title ?? '',
        reason,
        urlCount: hostItems.length,
        categories,
        recordCount: total,
        earliestRecordTime: new Date(hostItems[hostItems.length - 1].time).toISOString(),
        latestRecordTime: new Date(hostItems[0].time).toISOString(),
        members: hostItems.map(item => item.article),
      })
    } else if (hostItems.length >= 2 && (hostsByKey.get(key)?.size ?? 0) === 1) {
      const { total } = sumRecords(hostItems.map(item => item.article))
      singleHostRepeats.push({
        key,
        host,
        title: hostItems[0].article.title ?? '',
        urlCount: hostItems.length,
        recordCount: total,
        members: hostItems.map(item => item.article),
      })
    }
  }

  excludedTemplates.sort((a, b) => b.urlCount - a.urlCount || b.latestRecordTime.localeCompare(a.latestRecordTime) || a.host.localeCompare(b.host))
  singleHostRepeats.sort((a, b) => b.urlCount - a.urlCount || a.host.localeCompare(b.host))

  // Newest first, so checking against the first member bounds every pair.
  // Keep the rest eligible if one host alone filled the newest window.
  const eligible = [...unique.values()]
    .filter(item => !excludedIds.has(item.url))
    .sort(newestFirst)

  const groups: StoryEvidence[] = []
  const pending = new Set(eligible)
  for (const first of pending) {
    const items = [...pending].filter(item => item.key === first.key && first.time - item.time <= MAX_STORY_SPAN_MS)
    const hostCount = new Set(items.map(item => item.host)).size
    if (hostCount < 2) {
      pending.delete(first)
      continue
    }
    for (const item of items) pending.delete(item)
    groups.push(buildEvidence(items))
  }

  // Stable sort preserves recency and URL tie breaks within each host count.
  groups.sort((a, b) => b.hostCount - a.hostCount)

  return {
    groups,
    excludedTemplates,
    singleHostRepeats,
    boilerplateUrlCount: excludedIds.size,
    boilerplateHosts: [...boilerplateHostSet].sort(),
    pool: sampleDiversity(sliced),
  }
}

/**
 * Suggest related headlines within the first 240 supplied links. Keep the full
 * list available. Hosts may share copy, and the range covers latest coded records.
 */
export function groupRelatedHeadlines(articles: readonly Article[]): StoryGroup[] {
  return analyzeStories(articles).groups.map(({ members, hostCount, earliestRecordTime, latestRecordTime }) => ({
    members,
    hostCount,
    earliestRecordTime,
    latestRecordTime,
  }))
}
