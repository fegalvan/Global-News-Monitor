import { useEffect, useRef, useState } from 'react'
import { ExternalLink } from 'lucide-react'
import { queryParams, type Filters, type SourceCoverage } from './api'
import { categoryLabel, count, precisionLabels, sourceLink, utc } from './format'
import { sourceBreakdown } from './coverageSources'
import { PanelHeading } from './Panels'
import { useResource } from './useDashboard'
import './Coverage.css'

function savedSearch() {
  const text = new URLSearchParams(location.search).get('headline')?.trim() ?? ''
  return text.length <= 80 && /[\p{L}\p{N}]/u.test(text) && text.split(/\s+/).length <= 10 ? text : ''
}

export function Coverage({ filters, placeName, scope, refresh, unavailable, requested, totalRecords, externalSearch }: {
  filters: Filters | null; placeName: string; scope: string; refresh: number; unavailable: boolean
  requested: boolean; totalRecords?: number; externalSearch?: { text: string; id: number } | null
}) {
  const section = useRef<HTMLElement>(null)
  const searchInput = useRef<HTMLInputElement>(null)
  const [visible, setVisible] = useState(false)
  const [retry, setRetry] = useState(0)
  const [order, setOrder] = useState<'varied' | 'recent'>('varied')
  const [headlineInput, setHeadlineInput] = useState(savedSearch)
  const [headlineSearch, setHeadlineSearch] = useState(savedSearch)
  const [pagination, setPagination] = useState({ key: '', page: 1 })
  const [selection, setSelection] = useState({ scope: '', domain: '' })
  const domain = selection.scope === scope ? selection.domain : ''
  const pageKey = JSON.stringify([scope, domain, order, headlineSearch])
  const page = pagination.key === pageKey ? pagination.page : 1

  useEffect(() => {
    if (!externalSearch) return
    const clean = externalSearch.text.trim().slice(0, 80)
    if (clean) setVisible(true)
    searchInput.current?.setCustomValidity('')
    setHeadlineInput(clean)
    setHeadlineSearch(clean)
  }, [externalSearch])

  useEffect(() => {
    const restoreSearch = () => {
      const search = savedSearch()
      searchInput.current?.setCustomValidity('')
      setHeadlineInput(search)
      setHeadlineSearch(search)
    }
    globalThis.addEventListener('popstate', restoreSearch)
    return () => globalThis.removeEventListener('popstate', restoreSearch)
  }, [])

  useEffect(() => {
    const url = new URL(location.href)
    if (headlineSearch) url.searchParams.set('headline', headlineSearch)
    else url.searchParams.delete('headline')
    if (url.href !== location.href) history.replaceState(history.state, '', url)
  }, [headlineSearch])

  useEffect(() => {
    if (!section.current) return
    const observer = new IntersectionObserver(([entry]) => {
      if (entry.isIntersecting) {
        setVisible(true)
        observer.disconnect()
      }
    }, { rootMargin: '120px' })
    observer.observe(section.current)
    return () => observer.disconnect()
  }, [])

  const basePath = filters ? `/coverage?${queryParams(filters)}` : null
  const options = new URLSearchParams({ order: domain ? 'recent' : order })
  if (domain) options.set('domain', domain)
  if (headlineSearch) options.set('q', headlineSearch)
  if (page > 1) options.set('page', String(page))
  const path = basePath ? `${basePath}&${options}` : null
  const query = useResource<SourceCoverage>(path, refresh + retry, visible || requested)
  const data = query.data
  const previous = query.snapshot
  const summary = data ?? (basePath && previous?.path.startsWith(`${basePath}&`)
    ? previous.data : undefined)
  const breakdown = summary ? sourceBreakdown(summary) : []
  const showTotal = summary?.truncated && totalRecords != null && totalRecords > summary.inspected_records

  return (
    <section ref={section} className="panel coverage-panel" id="coverage" tabIndex={-1}>
      <PanelHeading title="Source Coverage" tag="Distinct article links"
        subtitle={`${placeName} · ${filters?.category ? categoryLabel(filters.category) : 'All categories'}`}>
        <a href="#events" className="outline-button">View event records</a>
      </PanelHeading>
      {summary ? (
        <div className="coverage-content">
          {filters && <p className="coverage-note">{utc(filters.start)} to {utc(filters.end)}</p>}
          <p className="coverage-counts">
            <span><strong>{count(summary.distinct_hosts)}</strong> hostnames</span>
            {summary.records_per_url != null && <span><strong>{summary.records_per_url.toFixed(2)}</strong> linked records per URL</span>}
            <span><strong>{count(summary.unique_urls)}</strong> distinct article links</span>
            <span><strong>{count(summary.linked_records)}</strong> of {count(summary.inspected_records)} inspected records with links</span>
          </p>
          <p className="coverage-note">
            {summary.truncated && <>Newest {count(summary.inspected_records)} {showTotal ? `of ${count(totalRecords)} retained` : 'matching'} records,
              back to {utc(summary.earliest_inspected)}. Narrow the dates to see older links. </>}
            Counts are before source and headline filters. One link can appear in several records.
          </p>
          {breakdown.length > 0 && <details className="coverage-source-breakdown">
            <summary>Compare sources by links and records</summary>
            <p className="coverage-note">Each share uses its column total. Select a source to filter the links below.</p>
            <table className="coverage-source-table">
              <thead><tr><th scope="col">Source</th><th scope="col">Distinct links</th><th scope="col">Linked records</th></tr></thead>
              <tbody>{breakdown.map((row) => {
                const host = row.domain
                return <tr key={host ?? 'other'}>
                  <th scope="row">{host ? <button type="button" className="text-button" aria-pressed={domain === host}
                    onClick={() => setSelection({ scope, domain: domain === host ? '' : host })}>{host}</button> : 'Other sources'}</th>
                  <td>{count(row.articles)} <span>{row.urlShare}</span></td>
                  <td>{count(row.records)} <span>{row.recordShare}</span></td>
                </tr>
              })}</tbody>
            </table>
          </details>}
          <form className="coverage-search" onSubmit={(event) => {
            event.preventDefault()
            setHeadlineSearch(headlineInput.trim())
          }}>
            <label htmlFor="coverage-headline">Search available headlines</label>
            <div>
              <input ref={searchInput} id="coverage-headline" type="search" value={headlineInput} maxLength={80}
                title="Enter up to ten words"
                onChange={(event) => {
                  const text = event.target.value.trim()
                  event.target.setCustomValidity(text && (!/[\p{L}\p{N}]/u.test(text) || text.split(/\s+/).length > 10)
                    ? 'Enter up to ten words with at least one letter or number.' : '')
                  setHeadlineInput(event.target.value)
                  if (!text) setHeadlineSearch('')
                }} />
              <button type="submit" className="outline-button">Search</button>
            </div>
          </form>
          {data?.source_urls != null && data.titled_urls != null && data.source_urls > 0 &&
            <p className="coverage-note">{count(data.titled_urls)} of {count(data.source_urls)} links
              {domain ? ' from this source' : ' in this sample'} have a headline.</p>}
          {data?.search_matches != null && <p className="coverage-note" role="status">
            {count(data.search_matches)} matching {data.search_matches === 1 ? 'headline' : 'headlines'} in this sample
          </p>}
          {summary.unique_urls > 0 && !domain && <label className="coverage-sort">Show links by
            <select aria-label="Order original links" value={order}
              onChange={(event) => setOrder(event.target.value === 'recent' ? 'recent' : 'varied')}>
              <option value="varied">Varied sources</option>
              <option value="recent">Most recent</option>
            </select>
          </label>}
          {(summary.domains.length > 0 || domain) && (
            <>
              <div className="coverage-sources" role="group" aria-label="Filter recent links by source domain">
                <button type="button" className="outline-button" aria-pressed={!domain}
                  onClick={() => setSelection({ scope, domain: '' })}>All sources</button>
                {summary.domains.map((source) => (
                  <button type="button" className="outline-button" key={source.domain} aria-pressed={domain === source.domain}
                    onClick={() => setSelection({ scope, domain: source.domain })}>
                    {source.domain} <span>{count(source.articles)}</span>
                  </button>
                ))}
              </div>
              <label className="coverage-source-select">Source
                <select aria-label="Source domain" value={domain} onChange={(event) => setSelection({ scope, domain: event.target.value })}>
                  <option value="">All sources</option>
                  {domain && !summary.domains.some((source) => source.domain === domain) && <option value={domain}>{domain}</option>}
                  {summary.domains.map((source) => <option key={source.domain} value={source.domain}>
                    {source.domain} ({count(source.articles)} {source.articles === 1 ? 'link' : 'links'})
                  </option>)}
                </select>
              </label>
            </>
          )}
          {data?.articles.length ? (
            <ul className="coverage-articles">
              {data.articles.map((article) => {
                const href = sourceLink(article.url, article.domain)
                return (
                  <li key={article.url}>
                    <div className="coverage-article-heading">
                      {href ? <a href={href} target="_blank" rel="noopener noreferrer">
                        <bdi>{article.title || article.domain}</bdi> <span className="sr-only">(opens in a new tab)</span><ExternalLink size={13} aria-hidden="true" />
                      </a> : <strong><bdi>{article.title || article.domain}</bdi></strong>}
                      <span className="event-category">{categoryLabel(article.category)}</span>
                    </div>
                    {article.title && <small>{article.domain}</small>}
                    <small>Latest record {utc(article.latest_record_time)} · {count(article.record_count)} {article.record_count === 1 ? 'coded record' : 'coded records'}</small>
                    <details className="coverage-record-details">
                      <summary>Record details</summary>
                      <small>GDELT coded {article.event_label}</small>
                      {article.title && <small>Page title from the GDELT Global Knowledge Graph</small>}
                      <small>Location in record: {article.location_name || article.country_name} · {precisionLabels[article.geographic_precision]}</small>
                      <small>Named in record: {[article.actor1_name, article.actor2_name].filter(Boolean).join(' / ') || 'Unavailable'}</small>
                      {article.gkg_themes?.length ? <small>GKG themes · {article.gkg_themes.join(' · ')}</small> : null}
                      {article.gkg_tone != null && <small>GKG tone {article.gkg_tone.toFixed(1)} · positive minus negative word percentage, not event severity</small>}
                      {article.gkg_slot && <small>GKG batch · {utc(article.gkg_slot)}</small>}
                      {article.gdelt_id && <small>GDELT ID {article.gdelt_id}{article.event_code && ` · CAMEO ${article.event_code}`}</small>}
                    </details>
                  </li>
                )
              })}
            </ul>
          ) : data && <p className="coverage-note">{page > 1 ? 'No links on this page. Try the previous page.'
            : headlineSearch && !data.titled_urls && data.source_urls ? 'This selection has links, but their headlines are unavailable. Clear the search to browse them.'
            : headlineSearch ? 'No available headlines match in this sample.'
            : domain ? 'No links from this domain in the current sample.'
            : 'No usable article links here. The dashboard normally keeps event details and links for 17 days.'}</p>}
          {(page > 1 || (data ?? previous?.data)?.has_more) && (
            <nav className="coverage-pagination" aria-label="News coverage pages">
              <button type="button" className="outline-button" disabled={page === 1 || !data && !query.error}
                onClick={() => setPagination({ key: pageKey, page: page - 1 })}>Previous</button>
              <span aria-live="polite">Page {page}</span>
              <button type="button" className="outline-button" disabled={!data?.has_more}
                onClick={() => setPagination({ key: pageKey, page: page + 1 })}>Next</button>
            </nav>
          )}
          {page === 6 && data && (data.search_matches ?? data.source_urls ?? 0) > 72 &&
            <p className="coverage-note">You’ve reached 72 links. Narrow the filters to explore more of this window.</p>}
          <details className="coverage-note">
            <summary>How links are counted</summary>
            <p>GNM groups identical URLs and shows up to 72 links from the inspected records. Search checks the available page titles in that sample. The time on a card comes from the latest coded record.</p>
          </details>
        </div>
      ) : null}
      {query.error || unavailable ? (
        <div className="coverage-content"><p role="alert">News coverage is temporarily unavailable.</p>
          {query.error && <button type="button" className="outline-button"
            onClick={() => setRetry((previous) => previous + 1)}>Retry coverage</button>}</div>
      ) : !data && <p className="panel-empty" role="status">{domain ? `Loading links from ${domain}…` : 'Loading news coverage…'}</p>}
    </section>
  )
}
