import { useMemo, useState } from 'react'
import { ArrowUpRight, Filter, Radio, ShieldAlert } from 'lucide-react'
import { queryParams, type Filters, type SourceCoverage } from './api'
import { categoryLabel, count, precisionLabels, sourceLink, utc } from './format'
import { sourceMix } from './sourceMix'
import {
  analyzeStories,
  latestHeadlines,
  type BoilerplateReason,
  type StoryEvidence,
} from './storyAnalysis'
import { useResource } from './useDashboard'
import './story-timeline.css'

type BriefingCoverage = SourceCoverage & {
  distinct_hosts?: number
  records_per_url?: number | null
}
type Article = SourceCoverage['articles'][number]
const modes = ['Latest', 'Across sites', 'Source mix'] as const

const boilerplateReasonLabels: Record<BoilerplateReason, string> = {
  single_host_cross_category: 'Same title repeated across categories',
  single_host_directory_template: 'Repeated station or directory template',
}

function ratioText(value: number | null | undefined) {
  return typeof value === 'number' && Number.isFinite(value) ? value.toFixed(2) : '—'
}

function axisTime(iso: string, includeDate: boolean) {
  const date = new Date(iso)
  const hhmm = date.toISOString().slice(11, 16)
  if (!includeDate) return `${hhmm} UTC`
  return `${date.toISOString().slice(5, 10)} ${hhmm}`
}

function Headline({ article }: { article: Article }) {
  const href = sourceLink(article.url, article.domain)
  return href && (
    <a href={href} target="_blank" rel="noopener noreferrer">
      <bdi>{article.title}</bdi><span className="sr-only"> (opens in a new tab)</span> <ArrowUpRight size={14} aria-hidden="true" />
    </a>
  )
}

function StoryGrowthTrack({ story }: { story: StoryEvidence }) {
  const { timeline, hostCount, urlCount, spanMinutes, initialHosts, hostsAddedAfterStart, earliestRecordTime, latestRecordTime } = story
  const crossDate = earliestRecordTime.slice(0, 10) !== latestRecordTime.slice(0, 10)
  const repeatLinkCount = urlCount - hostCount

  const W = 240
  const H = 30
  const padX = 6
  const padY = 5
  const plotW = W - padX * 2
  const plotH = H - padY * 2
  const baseY = padY + plotH
  const denomHosts = Math.max(1, hostCount - initialHosts)

  const coords = timeline.map((point, index) => {
    const x = spanMinutes > 0
      ? padX + (point.offsetMinutes / spanMinutes) * plotW
      : padX + ((index + 0.5) / Math.max(1, timeline.length)) * plotW
    const y = spanMinutes > 0
      ? baseY - ((point.cumulativeHosts - initialHosts) / denomHosts) * plotH
      : padY + plotH / 2
    return { x, y, point }
  })

  let lineD = ''
  let areaD = ''
  if (coords.length > 0) {
    lineD = `M ${coords[0].x.toFixed(1)} ${coords[0].y.toFixed(1)}`
    for (let i = 1; i < coords.length; i++) {
      const prev = coords[i - 1]
      const curr = coords[i]
      lineD += ` L ${curr.x.toFixed(1)} ${prev.y.toFixed(1)} L ${curr.x.toFixed(1)} ${curr.y.toFixed(1)}`
    }
    areaD = `${lineD} L ${coords[coords.length - 1].x.toFixed(1)} ${baseY} L ${coords[0].x.toFixed(1)} ${baseY} Z`
  }

  const deltaText = spanMinutes === 0
    ? 'Simultaneous batch'
    : hostsAddedAfterStart > 0
      ? `+${hostsAddedAfterStart} ${hostsAddedAfterStart === 1 ? 'host' : 'hosts'} after first seen`
      : `${hostCount} hosts at first seen`

  const ariaSummary = spanMinutes === 0
    ? `${hostCount} distinct hosts across ${urlCount} links at the same record time ${utc(earliestRecordTime)}.`
    : `${hostCount} distinct hosts across ${urlCount} links over ${Math.max(1, Math.round(spanMinutes))} minutes; ${deltaText}.`

  const repeatCoords = coords.filter((c) => !c.point.isNewHost)
  const newCoords = coords.filter((c) => c.point.isNewHost)

  return (
    <div className="story-growth">
      <div className="story-growth-top">
        <span>Host pickup · {story.growthLabel}</span>
        <span className="story-growth-delta">{deltaText}</span>
      </div>
      <svg className="story-growth-svg" viewBox={`0 0 ${W} ${H}`} role="img" aria-label={ariaSummary}>
        <line className="story-growth-grid" x1={padX} y1={padY} x2={W - padX} y2={padY} />
        <line className="story-growth-grid" x1={padX} y1={baseY} x2={W - padX} y2={baseY} />
        {spanMinutes > 0 && areaD && <path className="story-growth-area" d={areaD} />}
        {lineD && <path className="story-growth-line" d={lineD} />}
        {repeatCoords.map(({ x, y, point }) => (
          <circle key={`r-${point.url}`} className="story-dot-repeat" cx={x.toFixed(1)} cy={y.toFixed(1)} r="2.4" />
        ))}
        {newCoords.map(({ x, y, point }) => (
          <circle key={`n-${point.url}`} className="story-dot-new" cx={x.toFixed(1)} cy={y.toFixed(1)} r="3.1" />
        ))}
      </svg>
      <div className="story-growth-axis">
        <span>{spanMinutes === 0 ? utc(earliestRecordTime) : axisTime(earliestRecordTime, crossDate)}</span>
        {spanMinutes > 0 && <span>{axisTime(latestRecordTime, crossDate)}{crossDate ? ' UTC' : ''}</span>}
      </div>
      {repeatLinkCount > 0 && (
        <div className="story-growth-legend" aria-hidden="true">
          <span><i className="story-legend-new" /> First-seen host ({hostCount})</span>
          <span><i className="story-legend-repeat" /> Extra link, same host ({repeatLinkCount})</span>
        </div>
      )}
    </div>
  )
}

function Headlines({ data, onFilterCountry }: { data: BriefingCoverage; onFilterCountry?: (code: string) => void }) {
  const [active, setMode] = useState<typeof modes[number]>('Latest')
  const [diverseTies, setDiverseTies] = useState(true)
  const [limit, setLimit] = useState(8)
  const articles = useMemo(() => data.articles.filter(a => a.title?.trim() && sourceLink(a.url, a.domain)), [data])
  const orderedLatest = useMemo(() => diverseTies ? latestHeadlines(articles) : articles, [articles, diverseTies])
  const analysis = useMemo(() => analyzeStories(articles), [articles])
  const { groups, excludedTemplates, singleHostRepeats, boilerplateUrlCount, boilerplateHosts, pool } = analysis
  const boilerplateHostSet = useMemo(() => new Set(boilerplateHosts), [boilerplateHosts])
  const { n, ranked, effective } = useMemo(() => sourceMix(articles), [articles])

  const poolHosts = typeof data.distinct_hosts === 'number' && Number.isFinite(data.distinct_hosts)
    ? data.distinct_hosts
    : null
  const poolRecordsPerUrl = typeof data.records_per_url === 'number' && Number.isFinite(data.records_per_url)
    ? data.records_per_url
    : null

  const size = active === 'Across sites' ? groups.length : active === 'Latest' ? orderedLatest.length : ranked.length
  if (!n) return (
    <p className="panel-empty">
      No usable headlines in the inspected records. Titles arrive separately.{' '}
      <a href="#coverage">Check original links</a>
    </p>
  )

  return (
    <>
      <div className="feed-switch" role="group" aria-label="Browse headlines">
        {modes.map(label => (
          <button type="button" key={label} aria-pressed={active === label}
            onClick={() => { setMode(label); setLimit(8) }}>
            {label}{label === 'Across sites' && groups.length > 0 && ` (${groups.length})`}
          </button>
        ))}
      </div>
      <div className="story-diversity-strip" aria-label="Host diversity and records per URL">
        <div className="story-diversity-cell">
          <span className="story-diversity-label">Pool hosts</span>
          <strong>{poolHosts !== null ? count(poolHosts) : '—'}</strong>
          <small>{data.truncated ? 'sampled pool' : 'pre-filter pool'}</small>
        </div>
        <div className={`story-diversity-cell${poolRecordsPerUrl !== null && poolRecordsPerUrl >= 3 ? ' is-dense' : ''}`}>
          <span className="story-diversity-label">Records / URL</span>
          <strong>{ratioText(poolRecordsPerUrl)}</strong>
          <small>{count(data.linked_records)} / {count(data.unique_urls)}</small>
        </div>
        <div className={`story-diversity-cell${effective !== null && effective >= 10 ? ' is-diverse' : ''}`}>
          <span className="story-diversity-label">Effective hosts</span>
          <strong>{effective !== null ? effective.toFixed(1) : '<20'}</strong>
          <small>{count(ranked.length)} titled hosts</small>
        </div>
      </div>
      <div className="sample-span">
        <span>
          {data.has_more ? `Newest ${count(n)} of ${count(data.titled_urls ?? n)} titled` : `${count(n)} titled links`}
          {n < data.articles.length && ` (${count(data.articles.length - n)} skipped)`}
          {data.truncated && ` · ${count(data.inspected_records)} sampled`}
        </span>
        {active === 'Latest' && (
          <button type="button" className="tie-toggle" aria-pressed={diverseTies}
            onClick={() => setDiverseTies((current) => !current)}
            title="Interleaves publishers only when exact microsecond record times match">
            {diverseTies ? 'Tied times: varied' : 'Tied times: API order'}
          </button>
        )}
      </div>
      <div className="brief-scroll" tabIndex={0} aria-label="Headline results" role="region" key={active}>
        {active === 'Across sites' && (
          <>
            <p className="story-lead">
              Matching headlines ranked by distinct hostnames within 30 minutes.
              More hosts means wider pickup in this sample, not independent verification.
            </p>
            {!groups.length && <p className="story-lead">No cross-site matches in this sample. Try Latest or broaden the filters.</p>}
            {groups.slice(0, limit).map((story) => (
              <article className="story-card" key={story.id}>
                <div className="story-card-head">
                  <span className="story-host-badge">{story.hostCount} hosts</span>
                  <span className="story-stat"><strong>{count(story.urlCount)}</strong> {story.urlCount === 1 ? 'link' : 'links'}</span>
                  <span className={`story-stat${story.recordsPerUrl !== null && story.recordsPerUrl >= 3 ? ' story-stat-amber' : ''}`}>
                    <strong>{ratioText(story.recordsPerUrl)}</strong> rec/URL
                  </span>
                  <span className="story-stat">{story.growthLabel}</span>
                </div>
                <div className="story-title">
                  <Headline article={story.members[0]} />
                </div>
                <StoryGrowthTrack story={story} />
                <details className="story-disclosure">
                  <summary>
                    Inspect timeline ({story.urlCount} {story.urlCount === 1 ? 'link' : 'links'} · {story.hostCount} hosts · {count(story.recordCount)} {story.recordCount === 1 ? 'record' : 'records'})
                  </summary>
                  <ol className="story-timeline">
                    {story.timeline.map((point) => (
                      <li key={point.url} className={point.isNewHost ? 'is-new-host' : undefined}>
                        <div className="story-tl-meta">
                          <span>{utc(point.time)}</span>
                          {story.spanMinutes > 0 && (
                            <span className="story-tl-offset">+{Math.round(point.offsetMinutes)}m</span>
                          )}
                          <span className="story-tl-host">{point.host}</span>
                          <span className={`story-tl-tag${point.isNewHost ? ' is-new' : ''}`}>
                            {point.isNewHost ? `host #${point.cumulativeHosts}` : 'same host'}
                          </span>
                          <span>{count(point.article.record_count)} rec</span>
                          {point.article.category && <span>{categoryLabel(point.article.category)}</span>}
                        </div>
                        <Headline article={point.article} />
                      </li>
                    ))}
                  </ol>
                </details>
              </article>
            ))}
            {excludedTemplates.length > 0 && (
              <div className="story-guard-note" role="region" aria-label="Boilerplate guard exclusions">
                <div className="story-guard-head">
                  <ShieldAlert size={13} aria-hidden="true" />
                  <span>
                    {count(excludedTemplates.length)} repetitive single-host {excludedTemplates.length === 1 ? 'template' : 'templates'} excluded ({count(boilerplateUrlCount)} URLs)
                  </span>
                </div>
                <p>Kept out of grouped evidence so site descriptions do not look like cross-site pickup. All original links remain in Latest.</p>
                <details>
                  <summary>Review excluded originals</summary>
                  <ul className="story-guard-list">
                    {excludedTemplates.map((item) => (
                      <li key={`${item.host}\0${item.key}`}>
                        <div className="story-tl-meta">
                          <span className="story-tl-host">{item.host}</span>
                          <span>{count(item.urlCount)} URLs</span>
                          <span>{boilerplateReasonLabels[item.reason]}</span>
                        </div>
                        <span className="story-guard-title"><bdi>{item.title}</bdi></span>
                        <div className="story-guard-links">
                          {item.members.slice(0, 6).map((member, idx) => {
                            const href = sourceLink(member.url, member.domain)
                            return href && (
                              <a key={member.url.trim()} href={href} target="_blank" rel="noopener noreferrer">
                                Original {idx + 1} <ArrowUpRight size={11} aria-hidden="true" />
                              </a>
                            )
                          })}
                          {item.members.length > 6 && <span>+{count(item.members.length - 6)} more in Latest</span>}
                        </div>
                      </li>
                    ))}
                  </ul>
                </details>
              </div>
            )}
            {singleHostRepeats.length > 0 && (
              <p className="story-repeat-note">
                {count(singleHostRepeats.length)} additional single-host repeated {singleHostRepeats.length === 1 ? 'title' : 'titles'} stayed ungrouped (requires 2+ distinct hostnames). Originals remain in Latest.
              </p>
            )}
          </>
        )}
        {active === 'Latest' && (
          <>
            {orderedLatest.slice(0, limit).map(article => (
              <article key={article.url.trim()}>
                <div className="byline">
                  <strong>{article.domain}</strong> · {utc(article.latest_record_time)}
                </div>
                <Headline article={article} />
                <div className="brief-meta">
                  <span>{categoryLabel(article.category)}</span>
                  <span>{article.record_count} {article.record_count === 1 ? 'record' : 'records'}</span>
                  {article.country_code && onFilterCountry ? (
                    <button type="button" className="brief-country-btn"
                      onClick={() => onFilterCountry(article.country_code!)}
                      title={`Filter dashboard to ${article.country_name}`}>
                      <Filter size={11} aria-hidden="true" /> {article.country_name}
                    </button>
                  ) : <span>{article.country_name || 'Unknown country'}</span>}
                </div>
                {article.location_name && (
                  <div className="brief-place">
                    <bdi>{article.location_name}</bdi> · {precisionLabels[article.geographic_precision]}
                  </div>
                )}
              </article>
            ))}
          </>
        )}
        {active === 'Source mix' && (
          <>
            <div className="mix-summary-grid">
              <div className="mix-summary-box">
                <span>Inspected pool (pre-filter)</span>
                <strong>{poolHosts !== null ? `${count(poolHosts)} hosts` : '—'} · {ratioText(poolRecordsPerUrl)} rec/URL</strong>
                <small>
                  {count(data.linked_records)} records across {count(data.unique_urls)} unique URLs
                  {data.truncated ? ' (capped sample)' : ''}
                </small>
              </div>
              <div className="mix-summary-box">
                <span>Displayed titled sample</span>
                <strong>{count(ranked.length)} hosts · {ratioText(pool.recordsPerUrl)} rec/URL</strong>
                <small>
                  {count(n)} usable titled links · {count(pool.recordCount)} records
                </small>
              </div>
            </div>
            <p className="story-lead">
              {effective === null
                ? 'At least 20 titled links are needed to estimate host concentration.'
                : <>This titled sample is as concentrated as <strong>{effective.toFixed(1)} equally represented hosts</strong>.
                  {' '}Each distinct URL counts once; sites can still share owners or wire copy.</>}
            </p>
            {ranked.slice(0, limit).map(([domain, value]) => (
              <div key={domain} className="mix-row">
                <span className="mix-host-label">
                  <span>{domain}</span>
                  {boilerplateHostSet.has(domain) && (
                    <span className="mix-boilerplate-tag" title="Repeated single-host template excluded from Across sites grouping">
                      template
                    </span>
                  )}
                </span>
                <meter min={0} max={n} value={value}
                  aria-label={`${domain} share of links`} aria-valuetext={`${value} of ${n}`} />
                <strong>{value}</strong>
              </div>
            ))}
          </>
        )}
        {limit < size && (
          <button type="button" className="outline-button" onClick={() => setLimit(limit + 12)}>Show more</button>
        )}
      </div>
      <details className="sample-note">
        <summary>Method & sample ({utc(articles.at(-1)!.latest_record_time)} – {utc(articles[0].latest_record_time)})</summary>
        <p>Up to 240 newest titled links from {count(data.inspected_records)} {data.truncated ? 'most recent' : 'matching'} records.
          {' '}{count(data.titled_urls ?? 0)} of {count(data.unique_urls)} links had titles.
          Pool host counts and records/URL reflect all inspected linked records before title filtering.
          Times mark each link’s latest GDELT record (not article publication time).
          Repetitive single-host templates (repeated verbatim across categories or carrying 4+ generic section terms) are excluded from grouped evidence while all originals remain visible.
          Matching word sequences must fall within 30 minutes and cannot confirm an event alone.
          {' '}<a href="https://github.com/fegalvan/Global-News-Monitor/blob/main/docs/TECHNICAL_WALKTHROUGH.md#reading-the-headlines-together">Method</a></p>
      </details>
    </>
  )
}

export function Briefing({ filters, refresh, placeName, unavailable, scopeMismatch, onResetView, onFilterCountry }: {
  filters: Filters | null; refresh: number; placeName: string; unavailable: boolean
  scopeMismatch?: string | null; onResetView?: () => void; onFilterCountry?: (code: string) => void
}) {
  const [retry, setRetry] = useState(0)
  const query = useResource<BriefingCoverage>(
    filters ? `/briefing?${queryParams(filters, { include_geography: 'true' })}` : null,
    refresh + retry,
  )
  return (
    <section className="panel briefing" id="briefing" tabIndex={-1}>
      <div className="panel-heading">
        <div>
          <span className="panel-tag">Scheduled batch links</span>
          <h2><Radio size={15} aria-hidden="true" /> Latest Batch Feed</h2>
          <p>{placeName} · {filters?.category ? categoryLabel(filters.category) : 'All categories'}</p>
        </div>
        <a href="#coverage">Coverage <span aria-hidden="true">↓</span></a>
      </div>
      {scopeMismatch && (
        <div className="feed-scope-note" role="status">
          <span>{scopeMismatch}</span>
          {onResetView && <button type="button" onClick={onResetView}>Reset view</button>}
        </div>
      )}
      {query.data ? (
        <Headlines key={filters && queryParams(filters)} data={query.data} onFilterCountry={onFilterCountry} />
      ) : query.error || unavailable ? (
        <p className="panel-empty" role="alert">
          {query.error ? <>Batch feed unavailable. <button className="text-button" onClick={() => setRetry(retry + 1)}>Retry</button></>
            : 'Monitor data unavailable.'}
        </p>
      ) : <p className="panel-empty" role="status">Scanning titled links…</p>}
    </section>
  )
}
