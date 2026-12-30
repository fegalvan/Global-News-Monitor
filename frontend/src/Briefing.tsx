import { useMemo, useState } from 'react'
import { ArrowUpRight, Radio } from 'lucide-react'
import { queryParams, type Filters, type SourceCoverage } from './api'
import { categoryLabel, count, precisionLabels, sourceLink, utc } from './format'
import { sourceMix } from './sourceMix'
import { groupRelatedHeadlines } from './storyAnalysis'
import { useResource } from './useDashboard'

type Article = SourceCoverage['articles'][number]
const modes = ['Latest', 'Across sites', 'Source mix'] as const

function Headline({ article }: { article: Article }) {
  const href = sourceLink(article.url, article.domain)
  return href && <a href={href} target="_blank" rel="noopener noreferrer">
    <bdi>{article.title}</bdi><span className="sr-only"> (opens in a new tab)</span> <ArrowUpRight size={14} aria-hidden="true" />
  </a>
}

function Headlines({ data }: { data: SourceCoverage }) {
  const [active, setMode] = useState<typeof modes[number]>('Latest')
  const [limit, setLimit] = useState(8)
  const articles = useMemo(() => data.articles.filter(a => a.title?.trim() && sourceLink(a.url, a.domain)), [data])
  const groups = useMemo(() => groupRelatedHeadlines(articles), [articles])
  const { n, ranked, effective } = useMemo(() => sourceMix(articles), [articles])
  const size = active === 'Across sites' ? groups.length : active === 'Latest' ? articles.length : ranked.length
  if (!n) return <p className="panel-empty">No usable headlines in the inspected records. Titles arrive separately.
    {' '}<a href="#coverage">Check original links</a></p>

  return <>
    <div className="feed-switch" role="group" aria-label="Browse headlines">
      {modes.map(label => <button type="button" key={label} aria-pressed={active === label}
        onClick={() => { setMode(label); setLimit(8) }}>{label}{label === 'Across sites' && groups.length > 0 && ' (' + groups.length + ')'}</button>)}
    </div>
    <div className="sample-span">
      {data.has_more ? `Newest ${count(n)} of ${count(data.titled_urls ?? n)} titled links` : `${count(n)} usable links`}
      {n < data.articles.length && ` (${count(data.articles.length - n)} skipped)`}{data.truncated && ' · ' + count(data.inspected_records) + ' newest records sampled'}<br />
      Latest record times ·{' '}
      {utc(articles.at(-1)!.latest_record_time)} – {utc(articles[0].latest_record_time)}
    </div>
    <div className="brief-scroll" tabIndex={0} aria-label="Headline results" role="region" key={active}>
      {active === 'Across sites' && <>
        <p>Matching headlines ranked by distinct hostnames. Sites may share the same reporting.</p>
        {!groups.length && <p>No cross-site matches in this sample. Try Latest or broaden the filters.</p>}
        {groups.slice(0, limit).map(({ members, hostCount, earliestRecordTime, latestRecordTime }) =>
          <article key={members[0].url.trim()}>
            <div className="byline"><strong>{hostCount} hosts</strong> · {members[0].domain} · {utc(latestRecordTime)}</div>
            <Headline article={members[0]} />
            <details>
              <summary>Compare {members.length} links{earliestRecordTime !== latestRecordTime && ' and times'}</summary>
              <ol className="timeline">
                {members.slice().reverse().map(item => <li key={item.url.trim()}>
                  <div className="byline">{utc(item.latest_record_time)} · {item.domain}</div>
                  <Headline article={item} />
                </li>)}
              </ol>
            </details>
          </article>)}
      </>}
      {active === 'Latest' && <>
        <p>GDELT matches places mentioned in reporting. A place can be a passing reference.</p>
        {articles.slice(0, limit).map(article => <article key={article.url.trim()}>
          <div className="byline"><strong>{article.domain}</strong> · {utc(article.latest_record_time)}</div>
          <Headline article={article} />
          <div className="brief-meta">{categoryLabel(article.category)} · {article.country_name || 'Unknown country'}</div>
          <div className="brief-place">{article.location_name
            ? <><bdi>{article.location_name}</bdi> · {precisionLabels[article.geographic_precision]}</>
            : 'No place name in this record'}</div>
        </article>)}
      </>}
      {active === 'Source mix' && <>
        <p>{count(n)} links from {ranked.length} hostnames. Each link counts once. Sites can share owners and stories.</p>
        <p>{effective === null ? 'At least 20 links are needed to show concentration.'
          : <>This mix is as concentrated as <strong>{effective.toFixed(1)} equally represented sites</strong>.
            {' '}A few sites supplying most links will pull that number down.</>}</p>
        {ranked.slice(0, limit).map(([domain, value]) =>
          <div key={domain} className="mix-row"><span>{domain}</span><meter min={0} max={n} value={value}
            aria-label={domain + ' share of links'} aria-valuetext={value + ' of ' + n} /> <strong>{value}</strong></div>)}
      </>}
      {limit < size && <button type="button" className="outline-button" onClick={() => setLimit(limit + 12)}>Show more</button>}
    </div>
    <details className="sample-note">
      <summary>How this sample works</summary>
      <p>Up to 240 newest titled links from {count(data.inspected_records)} {data.truncated ? 'most recent' : 'matching'} records.
        {' '}{count(data.titled_urls ?? 0)} of {count(data.unique_urls)} links had titles. Times mark each link’s latest GDELT record.
        Coverage uses a separate sample of up to 72 links, including links without titles. Matching word sequences must fall within 30 minutes. A match alone cannot confirm an event.
        {' '}<a href="https://github.com/fegalvan/Global-News-Monitor/blob/main/docs/TECHNICAL_WALKTHROUGH.md#reading-the-headlines-together">Method</a></p>
    </details>
  </>
}

export function Briefing({ filters, refresh, placeName, unavailable }: {
  filters: Filters | null; refresh: number; placeName: string; unavailable: boolean
}) {
  const [retry, setRetry] = useState(0)
  const query = useResource<SourceCoverage>(filters ? '/briefing?' + queryParams(filters) : null, refresh + retry)
  return <section className="panel briefing" id="briefing" tabIndex={-1}>
    <div className="panel-heading">
      <div>
        <span className="panel-tag">Newest titled links</span>
        <h2><Radio size={15} aria-hidden="true" /> Live Signal Feed</h2>
        <p>{placeName} · {filters?.category ? categoryLabel(filters.category) : 'All categories'}</p>
      </div>
      <a href="#coverage">Explore coverage <span aria-hidden="true">↓</span></a>
    </div>
    {query.data ? <Headlines key={filters && queryParams(filters)} data={query.data} /> : query.error || unavailable
      ? <p className="panel-empty" role="alert">{query.error ? <>Signal feed unavailable. <button className="text-button"
          onClick={() => setRetry(retry + 1)}>Retry</button></> : 'Monitor data unavailable.'}</p>
      : <p className="panel-empty" role="status">Scanning titled links…</p>}
  </section>
}
