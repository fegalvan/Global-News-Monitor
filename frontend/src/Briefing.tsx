import { useMemo, useState } from 'react'
import { ArrowUpRight, Filter, Radio } from 'lucide-react'
import { queryParams, type Filters, type SourceCoverage } from './api'
import { categoryLabel, count, precisionLabels, sourceLink, utc } from './format'
import { sourceMix } from './sourceMix'
import { groupRelatedHeadlines, latestHeadlines } from './storyAnalysis'
import { useResource } from './useDashboard'

type Article = SourceCoverage['articles'][number]
const modes = ['Latest', 'Across sites', 'Source mix'] as const

function Headline({ article }: { article: Article }) {
  const href = sourceLink(article.url, article.domain)
  return href && (
    <a href={href} target="_blank" rel="noopener noreferrer">
      <bdi>{article.title}</bdi><span className="sr-only"> (opens in a new tab)</span> <ArrowUpRight size={14} aria-hidden="true" />
    </a>
  )
}

function Headlines({ data, onFilterCountry }: { data: SourceCoverage; onFilterCountry?: (code: string) => void }) {
  const [active, setMode] = useState<typeof modes[number]>('Latest')
  const [diverseTies, setDiverseTies] = useState(true)
  const [limit, setLimit] = useState(8)
  const articles = useMemo(() => data.articles.filter(a => a.title?.trim() && sourceLink(a.url, a.domain)), [data])
  const orderedLatest = useMemo(() => diverseTies ? latestHeadlines(articles) : articles, [articles, diverseTies])
  const groups = useMemo(() => groupRelatedHeadlines(articles), [articles])
  const { n, ranked, effective } = useMemo(() => sourceMix(articles), [articles])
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
            <p>Matching headlines ranked by distinct hostnames within 30 minutes. Sites may share wire reporting.</p>
            {!groups.length && <p>No cross-site matches in this sample. Try Latest or broaden the filters.</p>}
            {groups.slice(0, limit).map(({ members, hostCount, earliestRecordTime, latestRecordTime }) => (
              <article key={members[0].url.trim()}>
                <div className="byline"><strong>{hostCount} hosts</strong> · {members[0].domain} · {utc(latestRecordTime)}</div>
                <Headline article={members[0]} />
                <details>
                  <summary>Compare {members.length} links{earliestRecordTime !== latestRecordTime && ' and times'}</summary>
                  <ol className="timeline">
                    {members.slice().reverse().map(item => (
                      <li key={item.url.trim()}>
                        <div className="byline">{utc(item.latest_record_time)} · {item.domain}</div>
                        <Headline article={item} />
                      </li>
                    ))}
                  </ol>
                </details>
              </article>
            ))}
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
            <p>{count(n)} links from {ranked.length} hostnames. Each link counts once. Sites can share owners and stories.</p>
            <p>{effective === null ? 'At least 20 links are needed to show concentration.'
              : <>This mix is as concentrated as <strong>{effective.toFixed(1)} equally represented sites</strong>.
                {' '}A few sites supplying most links will pull that number down.</>}</p>
            {ranked.slice(0, limit).map(([domain, value]) => (
              <div key={domain} className="mix-row">
                <span>{domain}</span>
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
          {' '}{count(data.titled_urls ?? 0)} of {count(data.unique_urls)} links had titles. Times mark each link’s latest GDELT record (not article publication time).
          GDELT matches places mentioned in reporting, including passing references. Matching word sequences must fall within 30 minutes and cannot confirm an event alone.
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
  const query = useResource<SourceCoverage>(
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
