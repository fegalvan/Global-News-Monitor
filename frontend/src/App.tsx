import { lazy, Suspense, useCallback, useEffect, useMemo, useRef, useState } from 'react'
import type { FormEvent } from 'react'
import { Activity, ChartNoAxesColumn, CircleAlert, Globe2, List, MapPin, Newspaper, Radio, RefreshCw, Search, X } from 'lucide-react'
import { queryParams, type Bucket, type History, type Window } from './api'
import { categoryLabel, categories, count, coverageTotals, customWindow, freshnessStatus, isWeekly, liveWindow, percentage, readSelection, utc } from './format'
import { CategoryChart, CountryChart, EventFeed, PanelHeading } from './Panels'
import { CountryOverview, HistoricalAnalysis } from './Intelligence'
import { PhotoReports } from './PhotoReports'
import { Insight } from './Insight'
import { Briefing } from './Briefing'
import { Coverage } from './Coverage'
import { useDashboard, useFreshness, useResource } from './useDashboard'

const ActivityMap = lazy(() => import('./ActivityMap'))
const VolumeChart = lazy(() => import('./VolumeChart'))
const screens = [
  { id: 'overview', label: 'Overview', icon: Globe2 },
  { id: 'briefing', label: 'Feed', icon: Radio },
  { id: 'indicators', label: 'Trends', icon: Activity },
  { id: 'coverage', label: 'Coverage', icon: Newspaper },
  { id: 'events', label: 'Records', icon: List },
  { id: 'observations', label: 'World Window', icon: Globe2 },
]

function buildSelectionUrl(country: string, category: string, mode: string, custom: Window | null, keepHeadline = true) {
  const url = new URL(location.href)
  const params = {
    country, category, days: mode === '7' ? '7' : '',
    start: mode === 'custom' ? custom?.start : '', end: mode === 'custom' ? custom?.end : '',
  }
  for (const [key, value] of Object.entries(params)) {
    if (value) url.searchParams.set(key, value)
    else url.searchParams.delete(key)
  }
  if (!keepHeadline) url.searchParams.delete('headline')
  return url
}

export default function App() {
  const [navigation, setNavigation] = useState(() => location.hash.slice(1) || 'overview')
  const [initial] = useState(() => readSelection(new URLSearchParams(location.search)))
  const [country, setCountry] = useState(initial.country)
  const [category, setCategory] = useState(initial.category)
  const [mode, setMode] = useState(initial.mode)
  const [custom, setCustom] = useState<Window | null>(initial.custom)
  const [filtersOpen, setFiltersOpen] = useState(() => !globalThis.matchMedia('(max-width: 680px)').matches)
  const [customOpen, setCustomOpen] = useState(false)
  const [rangeError, setRangeError] = useState(false)
  const [refresh, setRefresh] = useState(0)
  const [resetKey, setResetKey] = useState(0)
  const [countryQuery, setCountryQuery] = useState('')
  const [countryLookupError, setCountryLookupError] = useState('')
  const [headlineJump, setHeadlineJump] = useState('')
  const [mobileHeroTab, setMobileHeroTab] = useState<'map' | 'feed'>(() => location.hash === '#briefing' ? 'feed' : 'map')
  const [viewRegion, setViewRegion] = useState('global')
  const [clockUtc, setClockUtc] = useState(() => new Date().toISOString().slice(11, 19) + ' UTC')
  const [mapResetToken, setMapResetToken] = useState(0)
  const [headlineJumpToken, setHeadlineJumpToken] = useState<{ text: string; id: number } | null>(null)
  const isPopping = useRef(false)
  const hasMounted = useRef(false)
  const freshness = useFreshness(refresh)

  useEffect(() => {
    const timer = globalThis.setInterval(() => setClockUtc(new Date().toISOString().slice(11, 19) + ' UTC'), 1000)
    return () => globalThis.clearInterval(timer)
  }, [])

  const exportTime = mode === 'custom' ? null : freshness.data?.latest_export_time_utc ?? null
  const window = useMemo(
    () => mode === 'custom' && custom ? custom : liveWindow(mode === '7' ? 7 : 1, exportTime),
    // Manual refresh resolves a new live window even when the export is unchanged.
    [mode, custom, exportTime, refresh, freshness.checked, freshness.error],
  )
  const hours = (Date.parse(window.end) - Date.parse(window.start)) / 3_600_000
  const bucket: Bucket = hours <= 48 ? 'hour' : 'day'
  const scope = JSON.stringify([country, category, mode, mode === 'custom' ? custom : null])
  const board = useDashboard({ ...window, country, category }, bucket, scope, freshness.checked, refresh)
  const analytics = board.data?.analytics
  const trends = useResource<History>(board.data ? `/history?${queryParams(board.data.filters)}` : null, refresh)
  const displayedWindow = board.data?.filters ?? window
  const countries = useMemo(() => board.countries.filter((row) => row.country_code).sort(
    (a, b) => Number(b.country_code === 'US') - Number(a.country_code === 'US')
      || a.country_name.localeCompare(b.country_name) || a.country_code!.localeCompare(b.country_code!),
  ), [board.countries])
  const toggleCountry = useCallback((code: string) => {
    setCountry((previous) => previous === code ? '' : code)
  }, [])
  const openCountry = useCallback((code: string) => {
    // Update scope in place without jumping scroll away from the map.
    setCountry(code)
  }, [])
  const toggleCategory = (code: string) => setCategory((previous) => previous === code ? '' : code)
  const countryName = countries.find((row) => row.country_code === country)?.country_name ?? country

  useEffect(() => {
    const updateNavigation = () => {
      setNavigation(location.hash.slice(1) || 'overview')
      if (location.hash === '#briefing') setMobileHeroTab('feed')
      if (!location.hash || location.hash === '#overview') setMobileHeroTab('map')
    }
    const restoreSelection = () => {
      updateNavigation()
      isPopping.current = true
      const saved = readSelection(new URLSearchParams(location.search))
      setCountry(saved.country)
      setCategory(saved.category)
      setMode(saved.mode)
      setCustom(saved.custom)
      setCustomOpen(false)
      setRangeError(false)
    }
    globalThis.addEventListener('hashchange', updateNavigation)
    globalThis.addEventListener('popstate', restoreSelection)
    return () => {
      globalThis.removeEventListener('hashchange', updateNavigation)
      globalThis.removeEventListener('popstate', restoreSelection)
    }
  }, [])

  const hasTrends = Boolean(trends.data)
  useEffect(() => {
    const section = location.hash && document.getElementById(navigation)
    const main = document.getElementById('main')
    if (!section || !main) return
    const align = () => section.scrollIntoView()
    const observer = new ResizeObserver(align)
    const listeners = new AbortController()
    const stop = () => {
      observer.disconnect()
      listeners.abort()
    }
    align()
    observer.observe(main)
    globalThis.addEventListener('pageshow', align, { signal: listeners.signal })
    for (const event of ['wheel', 'touchstart', 'pointerdown', 'keydown']) {
      globalThis.addEventListener(event, stop, { signal: listeners.signal, passive: true })
    }
    return stop
  }, [navigation, hasTrends])

  // Push history entries on explicit filter changes so browser Back/Forward navigate filters.
  useEffect(() => {
    const url = buildSelectionUrl(country, category, mode, custom)
    if (!hasMounted.current) {
      hasMounted.current = true
      if (url.href !== location.href) history.replaceState(history.state, '', url)
      return
    }
    if (isPopping.current) {
      isPopping.current = false
      return
    }
    if (url.href !== location.href) history.pushState(history.state, '', url)
  }, [country, category, mode, custom])

  function changeMode(value: string) {
    setRangeError(false)
    if (value === 'custom') {
      setCustomOpen(true)
    } else {
      setMode(value === '7' ? '7' : '1')
      setCustomOpen(false)
    }
  }

  function applyCustom(event: FormEvent<HTMLFormElement>) {
    event.preventDefault()
    const values = new FormData(event.currentTarget)
    const parsed = customWindow(String(values.get('start')), String(values.get('end')))
    setRangeError(!parsed)
    if (parsed) {
      setCustom(parsed)
      setMode('custom')
      setCustomOpen(false)
    }
  }

  function submitCountryLookup(event: FormEvent<HTMLFormElement>) {
    event.preventDefault()
    const needle = countryQuery.trim().toLowerCase()
    if (!needle) {
      setCountryLookupError('')
      return
    }
    const match = countries.find((row) =>
      row.country_code?.toLowerCase() === needle
      || row.country_name.toLowerCase() === needle
      || `${row.country_name} (${row.country_code})`.toLowerCase() === needle,
    ) ?? countries.find((row) => row.country_name.toLowerCase().includes(needle))
    if (match?.country_code) {
      setCountry(match.country_code)
      setCountryQuery('')
      setCountryLookupError('')
    } else {
      setCountryLookupError(`No country matches “${countryQuery.trim()}”.`)
    }
  }

  function submitHeadlineJump(event: FormEvent<HTMLFormElement>) {
    event.preventDefault()
    const text = headlineJump.trim()
    if (!text) return
    setHeadlineJumpToken((prev) => ({ text, id: (prev?.id ?? 0) + 1 }))
    location.hash = 'coverage'
    document.getElementById('coverage')?.scrollIntoView({ behavior: 'smooth' })
  }

  function resetAllFilters() {
    setCountry('')
    setCategory('')
    changeMode('1')
    setCountryQuery('')
    setCountryLookupError('')
    setHeadlineJump('')
    setHeadlineJumpToken((prev) => ({ text: '', id: (prev?.id ?? 0) + 1 }))
    setResetKey((current) => current + 1)
    setMapResetToken((current) => current + 1)
  }

  function refreshNow() {
    setRefresh((current) => current + 1)
  }

  const status = freshnessStatus(freshness.data?.status, freshness.error)
  const topCategory = analytics?.category_counts[0]
  const updates = analytics && coverageTotals(analytics.coverage)
  const incomplete = updates && (!updates.expected || updates.completed < updates.expected)
  const missing = incomplete && !analytics?.summary.total_events
  const hasFilters = Boolean(country || category || mode !== '1' || customOpen)
  const viewLabelMap: Record<string, string> = {
    global: 'Worldwide', americas: 'Americas', europe: 'Europe', mena: 'MENA', asia: 'Asia-Pac', africa: 'Africa',
  }
  const scopeMismatch = viewRegion && viewRegion !== 'global'
    ? `View: ${viewLabelMap[viewRegion] ?? viewRegion} · Feed: ${countryName || 'Worldwide'}`
    : null
  const metrics = [
    { label: 'Coded event records', value: analytics && count(analytics.summary.total_events), icon: Activity,
      detail: incomplete ? 'Partial coverage' : 'GDELT automated news coverage' },
    { label: 'Countries reported', value: analytics && count(analytics.summary.countries_with_events), icon: Globe2,
      detail: 'Distinct action locations' },
    { label: 'Geolocated on map', value: analytics && count(analytics.summary.geolocated_events), icon: MapPin,
      detail: analytics?.summary.total_events
        ? `${percentage(analytics.summary.geolocated_events, analytics.summary.total_events, 1)} of selected records`
        : 'With valid coordinates' },
    { label: 'Top category', value: topCategory && categoryLabel(topCategory.primary_category), icon: ChartNoAxesColumn,
      detail: topCategory ? `${count(topCategory.count)} records` : 'By record count' },
  ]

  return (
    <div className="shell">
      <a className="skip-link" href="#main">Skip to dashboard</a>
      <header className="sidebar">
        <a href="#overview" className="brand">
          <div className="brand-icon" aria-hidden="true">
            <svg viewBox="0 0 32 32" width="20" height="20">
              <circle cx="16" cy="16" r="10.5" fill="none" stroke="currentColor" strokeWidth="2" />
              <ellipse cx="16" cy="16" rx="5" ry="10.5" fill="none" stroke="currentColor" strokeWidth="1.6" />
              <path d="M5.8 16h20.4" stroke="currentColor" strokeWidth="1.6" />
            </svg>
          </div>
          <span><span className="brand-full">Global News Monitor</span><span className="brand-short">GNM</span> <small>v2.0.0</small></span>
        </a>
        <nav className="desktop-nav" aria-label="Monitor sections">
          {screens.map(({ id, label, icon: Icon }) => (
            <a key={id} href={`#${id}`} aria-current={navigation === id ? 'location' : undefined}>
              <Icon size={15} aria-hidden="true" />{label}
            </a>
          ))}
        </nav>
        <div className="sidebar-ops">
          <details className="freshness-popover">
            <summary className={`status-pill ${status.tone}`} role="status">
              <i aria-hidden="true" />{status.label}
            </summary>
            <div className="freshness-menu">
              <dl>
                <dt>Latest batch slot</dt><dd>{utc(freshness.data?.latest_export_time_utc ?? null)}</dd>
                <dt>Processed</dt><dd>{utc(freshness.data?.latest_export_completed_at_utc ?? null)}</dd>
                <dt>Selected window</dt><dd>{utc(displayedWindow.start)} → {utc(displayedWindow.end)}</dd>
                {updates && updates.expected > 0 && (
                  <>
                    <dt>Export detail</dt>
                    <dd>{count(updates.completed)}/{count(updates.expected)} complete</dd>
                  </>
                )}
                <dt>Retention</dt><dd>17d record detail · 90d hourly counts</dd>
              </dl>
              <p>GDELT labels each batch by scheduled slot; files can arrive early. Reporting volume reflects observed coverage, not independent verification.</p>
            </div>
          </details>
          <span className="utc-clock" aria-label="Current UTC time">{clockUtc}</span>
          <button type="button" className="icon-button" title="Refresh monitor" aria-label="Refresh monitor"
            disabled={board.loading} onClick={refreshNow}><RefreshCw size={14} /></button>
        </div>
      </header>

      <main id="main" className="workspace" tabIndex={-1}>
        <section className="scope-bar" id="overview" aria-label="Dashboard scope and filters">
          <div className="scope-title-row">
            <div className="scope-title">
              <h1>{countryName ? `${countryName}` : 'Global'}</h1>
              <span className="scope-subtitle">GDELT news-event reporting · {mode === 'custom' ? 'Custom UTC' : mode === '7' ? '7 days' : '24 hours'}</span>
            </div>
            <div className="window-line">
              <span>{utc(displayedWindow.start)} → {utc(displayedWindow.end)}</span>
              {updates && updates.expected > 0 && (
                <span className="window-meter">
                  <meter min={0} max={updates.expected} value={updates.completed}
                    aria-label="Scheduled source exports with complete detail"
                    aria-valuetext={`${updates.completed} of ${updates.expected} exports`} />
                  {count(updates.completed)}/{count(updates.expected)} exports
                </span>
              )}
              <span role="status" data-role="refresh-note">
                {board.loading ? 'Refreshing…' : board.data ? `Synced ${utc(board.data.refreshedAt)}` : ''}
              </span>
            </div>
          </div>

          <details className="filters-panel" open={filtersOpen} onToggle={event => setFiltersOpen(event.currentTarget.open)}>
            <summary>Filters · {countryName || 'Global'} · {category ? categoryLabel(category) : 'All categories'}
              {' · '}{mode === 'custom' ? 'Custom UTC' : mode === '7' ? '7D' : '24H'}</summary>
            <div className="filter-grid">
              <label>Country<select aria-label="Country" value={country} onChange={(event) => setCountry(event.target.value)}>
                <option value="">All countries</option>
                {country && !countries.some((row) => row.country_code === country) && <option value={country}>{country}</option>}
                {countries.map((row) => <option key={row.country_code} value={row.country_code ?? ''}>
                  {row.country_name} ({row.country_code})
                </option>)}
              </select></label>
              <form className="quick-country-form" onSubmit={submitCountryLookup}>
                <label>Jump to country
                  <input type="search" list="gnm-country-options" value={countryQuery} placeholder="Type name or code…"
                    onChange={(event) => { setCountryQuery(event.target.value); if (countryLookupError) setCountryLookupError('') }} />
                </label>
                {countryLookupError && <small className="range-error" role="status">{countryLookupError}</small>}
                <datalist id="gnm-country-options">
                  {countries.map((row) => <option key={row.country_code} value={`${row.country_name} (${row.country_code})`} />)}
                </datalist>
              </form>
              <label>Category<select aria-label="Category" value={category} onChange={(event) => setCategory(event.target.value)}>
                <option value="">All categories</option>
                {categories.map((item) => <option key={item} value={item}>{categoryLabel(item)}</option>)}
              </select></label>
              <label>Time window<select aria-label="Time window" value={customOpen ? 'custom' : mode} onChange={(event) => changeMode(event.target.value)}>
                <option value="1">Last 24 hours</option>
                <option value="7">Last 7 days</option>
                <option value="custom">Custom UTC</option>
              </select></label>
              <button className="text-button reset-filters" type="button"
                disabled={!hasFilters} onClick={resetAllFilters}>
                Reset
              </button>
            </div>
            {customOpen && (
              <form className="custom-range" onSubmit={applyCustom}>
                <label>Start (UTC)<input type="datetime-local" name="start" defaultValue={window.start.slice(0, 16)} required /></label>
                <label>End (UTC)<input type="datetime-local" name="end" defaultValue={window.end.slice(0, 16)} required /></label>
                <div><button type="submit" className="outline-button">Apply range</button>
                  <button type="button" className="text-button" onClick={() => { setCustomOpen(false); setRangeError(false) }}>Cancel</button>
                </div>
                {rangeError && <span className="range-error" role="alert">Choose an end after the start and a range of at most 30 days.</span>}
              </form>
            )}
          </details>

          <div className="scope-chip-strip" role="group" aria-label="Active filters and headline search">
            {country && (
              <button type="button" className="scope-chip" onClick={() => setCountry('')} aria-label={`Clear country filter ${countryName}`}>
                {countryName} ({country}) <X size={13} aria-hidden="true" />
              </button>
            )}
            {category && (
              <button type="button" className="scope-chip" onClick={() => setCategory('')} aria-label={`Clear category filter ${categoryLabel(category)}`}>
                {categoryLabel(category)} <X size={13} aria-hidden="true" />
              </button>
            )}
            {scopeMismatch && (
              <button type="button" className="scope-chip scope-chip-muted" onClick={() => setMapResetToken((n) => n + 1)}>
                {scopeMismatch} · Reset view
              </button>
            )}
            <form className="inline-headline-search" onSubmit={submitHeadlineJump}>
              <Search size={13} aria-hidden="true" />
              <input type="search" value={headlineJump} placeholder="Search headlines in Coverage…"
                aria-label="Search headlines in Coverage" maxLength={80}
                onChange={(event) => setHeadlineJump(event.target.value)} />
              <button type="submit">Go</button>
            </form>
          </div>
        </section>

        {incomplete && updates && <p className="window-warning" role="status">
          <strong>{updates.expected ? `${count(updates.completed)} of ${count(updates.expected)} updates have complete detail.` : 'No scheduled updates in this range.'}</strong>{' '}
          {updates.expired > 0 && `${count(updates.expired)} expired. `}
          {missing ? 'No retained records here. Older counts may still be available.'
            : 'Totals and the map use remaining records. The chart skips incomplete intervals.'}
          {' '}<a href="#indicators">Check reporting history</a>
        </p>}
        {board.error && (
          <div className="api-error" role="alert">
            <CircleAlert size={18} />
            <span>{board.data ? 'Refresh failed. Showing the last successful result for this selection.'
              : 'Monitor data is temporarily unavailable.'}</span>
            <button type="button" className="outline-button" onClick={refreshNow}>Try again</button>
          </div>
        )}

        <div className="mobile-hero-switch" role="group" aria-label="Switch mobile primary view">
          <button type="button" aria-pressed={mobileHeroTab === 'map'} onClick={() => setMobileHeroTab('map')}>
            <Globe2 size={14} aria-hidden="true" /> Map
          </button>
          <button type="button" aria-pressed={mobileHeroTab === 'feed'} onClick={() => setMobileHeroTab('feed')}>
            <Radio size={14} aria-hidden="true" /> Latest Feed
          </button>
        </div>

        <div className="overview-grid" data-mobile-tab={mobileHeroTab}>
          <section className="panel map-panel">
            <PanelHeading title="Global Activity Map" tag="Reporting volume" subtitle="Grid clicks inspect a cell. Countries mode filters directly. Region buttons only change the view." />
            <Suspense fallback={<div className="map-frame map-fallback">Loading world map…</div>}>
              <ActivityMap filters={board.data?.filters ?? null} countries={board.countries} activeCountry={country}
                totals={analytics?.country_counts} truncated={analytics?.country_counts_truncated}
                onCountry={openCountry} pending={board.loading} geolocated={analytics?.summary.geolocated_events}
                refresh={refresh} resetKey={resetKey} resetViewToken={mapResetToken}
                onRegionChange={setViewRegion} />
            </Suspense>
          </section>
          <Briefing unavailable={board.error && !board.data} filters={board.data?.filters ?? null}
            placeName={countryName || 'Worldwide'} refresh={refresh}
            scopeMismatch={scopeMismatch} onResetView={() => setMapResetToken((n) => n + 1)}
            onFilterCountry={openCountry} />
        </div>

        <section className="telemetry-strip" aria-label="Selected activity summary">
          {metrics.map(({ label, value, detail, icon: Icon }) => (
            <div className="telemetry-cell" key={label}>
              <div className="telemetry-label"><Icon size={13} aria-hidden="true" /><span>{label}</span></div>
              <strong>{missing ? '—' : value ?? '—'}</strong>
              <small>{detail}</small>
            </div>
          ))}
        </section>

        {country && <CountryOverview name={countryName} filters={board.data?.filters ?? null}
          analytics={analytics} refresh={refresh} unavailable={board.error && !board.data} />}

        {trends.data && board.data && <Insight data={trends.data} filters={board.data.filters} week={isWeekly(board.data.filters)} />}

        <div className="overview-side">
          <Suspense fallback={<section className="panel volume-panel"><PanelHeading title="Reporting over time" />
            <p className="panel-empty">Loading activity chart…</p></section>}>
            <VolumeChart analytics={analytics} window={displayedWindow} bucket={board.data?.bucket ?? bucket} loading={board.loading} />
          </Suspense>
          <CountryChart analytics={analytics} country={country} onCountry={toggleCountry} loading={board.loading} />
        </div>

        <div className="analysis-grid">
          <CategoryChart analytics={analytics} category={category} onCategory={toggleCategory} loading={board.loading} />
          <HistoricalAnalysis filters={board.data?.filters ?? null} query={trends}
            unavailable={board.error && !board.data} placeName={countryName || 'Worldwide'} />
        </div>
        <Coverage filters={board.data?.filters ?? null} placeName={countryName || 'Worldwide'} scope={scope} refresh={refresh}
          requested={navigation === 'coverage'} unavailable={board.error && !board.data}
          totalRecords={analytics?.summary.total_events} externalSearch={headlineJumpToken} />
        <EventFeed page={board.data?.events} loading={board.loading} loadingPage={board.loadingPage}
          pageError={board.pageError} loadMore={board.loadMore} />
        <PhotoReports refresh={refresh} />
        <footer className="workspace-footer">
          <span>Source coverage varies by place and time. Treat changes as reporting signals, not verified event totals.</span>
          <span>Latest reported event date {freshness.data?.latest_event_occurrence_date ?? '—'} · Map boundaries: Natural Earth (world-atlas ISC)</span>
        </footer>
      </main>

      <nav className="mobile-bottom-nav" aria-label="Monitor sections">
        {screens.map(({ id, label, icon: Icon }) => (
          <a key={id} href={`#${id}`} aria-current={navigation === id ? 'location' : undefined}>
            <Icon size={17} aria-hidden="true" /><span>{id === 'observations' ? 'World' : label}</span>
          </a>
        ))}
      </nav>
    </div>
  )
}
