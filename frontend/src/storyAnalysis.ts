import type { SourceCoverage } from './api'

type Article = SourceCoverage['articles'][number]
export type StoryGroup = {
  members: Article[]
  hostCount: number
  earliestRecordTime: string
  latestRecordTime: string
}

// The briefing endpoint returns at most 240 titled URLs. The v1.3 follow-up compared three adjacent 15-minute exports.
const SAMPLE_LIMIT = 240
const MAX_SPAN = 30 * 60_000

function recordTime(value: string) {
  // Require a zone and reject calendar overflows that Date.parse silently rolls forward.
  if (!/^\d{4}-\d\d-\d\dT(?:[01]\d|2[0-3]):\d\d:\d\d(?:\.\d{1,6})?(?:Z|[+-]\d\d:\d\d)$/.test(value)) return NaN
  const date = value.slice(0, 10)
  const midnight = Date.parse(date)
  if (!Number.isFinite(midnight) || new Date(midnight).toISOString().slice(0, 10) !== date) return NaN
  return Date.parse(value)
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
      const host = article.domain.toLowerCase().replace(/^www\./, '')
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

type Candidate = { article: Article, url: string, host: string, time: number, key: string }

function candidate(article: Article): Candidate | null {
  const { title, latest_record_time: timestamp } = article
  if (!title || title.length > 500 || !timestamp || timestamp.length > 32) return null
  if (!article.url || article.url.length > 4096 || !article.domain || article.domain.length > 253) return null
  const time = recordTime(timestamp)
  if (!Number.isFinite(time)) return null
  const url = article.url.trim()
  const hostname = /^https?:\/\/([a-z0-9][a-z0-9.-]*\.[a-z][a-z0-9-]*)(?::(?:80|443))?(?:[/?#]|$)/i.exec(url)?.[1]
  if (!hostname || hostname.toLowerCase() !== article.domain.toLowerCase() || /[\s\\]/.test(url)) return null
  const host = hostname.toLowerCase().replace(/^www\./, '')
  const key = headlineKey(title, host)
  return key ? { article, url, host, time, key } : null
}

function newestFirst(a: Candidate, b: Candidate) {
  return b.time - a.time || (a.url < b.url ? -1 : a.url > b.url ? 1 : 0)
}

/**
 * Suggest related headlines within the first 240 supplied links. Keep the full
 * list available. Hosts may share copy, and the range covers latest coded records.
 */
export function groupRelatedHeadlines(articles: readonly Article[]): StoryGroup[] {
  const unique = new Map<string, Candidate>()
  for (const article of articles.slice(0, SAMPLE_LIMIT)) {
    const item = candidate(article)
    if (!item) continue
    const previous = unique.get(item.url)
    if (!previous || item.time > previous.time || (item.time === previous.time && item.key < previous.key)) {
      unique.set(item.url, item)
    }
  }

  // Newest first, so checking against the first member bounds every pair.
  // Keep the rest eligible if one host alone filled the newest window.
  const groups: StoryGroup[] = []
  const pending = new Set([...unique.values()].sort(newestFirst))
  for (const first of pending) {
    const items = [...pending].filter(item => item.key === first.key && first.time - item.time <= MAX_SPAN)
    const hostCount = new Set(items.map(item => item.host)).size
    if (hostCount < 2) {
      pending.delete(first)
      continue
    }
    for (const item of items) pending.delete(item)
    groups.push({
      members: items.map(item => item.article),
      hostCount,
      earliestRecordTime: new Date(items[items.length - 1].time).toISOString(),
      latestRecordTime: new Date(first.time).toISOString(),
    })
  }

  // Stable sort preserves recency and URL tie breaks within each host count.
  return groups.sort((a, b) => b.hostCount - a.hostCount)
}
